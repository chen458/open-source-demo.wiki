# 1、继承体系
![继承图](https://github.com/chen458/open-source-demo/blob/master/hystrix-demo/src/main/resources/static/image/%E7%BB%A7%E6%89%BF%E5%9B%BE.png)
HystrixCommand 定义不同构造器和配置类 HystrixCommand.Setter。包含
* HystrixCommandGroupKey：指定命令组名(CommandGroup)。用于对依赖操作分组,便于统计,汇总等.
* HystrixCommandKey：每个CommandKey代表一个依赖抽象,相同的依赖要使用相同的CommandKey名称。
* HystrixThreadPoolKey：线程隔离，同一依赖的不同远程调用如,可以使用HystrixThreadPoolKey做隔离区分。
* HystrixCommandProperties.Setter：公共配置
* HystrixThreadPoolProperties.Setter：线程池配置
AbstractCommand：主要实现功能类
# 2、数据流
![Hystrix数据流图](https://github.com/chen458/open-source-demo/blob/master/hystrix-demo/src/main/resources/static/image/Hystrix%E6%95%B0%E6%8D%AE%E6%B5%81.jpg)
注：
* HystrixBadRequestException的错误异常是不会进行回调fallBack处理的。
* 如果支持缓存，hystrix将真实的主题对象转换成支持缓存的主题对象。记录需要发送主题的观察者的数量，没发送一个消息，该数值减一，直到改数值变为0，才会真实unsubscribe()原始的主题对象。

# 3、工作流程
## 1）创建一个实例继承 HystrixCommand。图中第1步。
```
//HystrixCommand 实例化。T 为返回数据类型
class HelloWorldCommand extends HystrixCommand<T>{
    public HelloworldCommand(){
        //设置参数：GroupKey,CommandKey,ThreadPoolKey,Properties 等
        super(HystrixCommand.Setter…);   
    }
    // 执行业务逻辑
    protected T run(){…}

    //异常、超时、线程拒绝、熔断 后执行方法
    protected Result getFallback(){...}
} 
```
## 2）调用。图中第2步
```
//阻塞调用，内部通过 queue.get() 实现
T syn_result = new HelloWorldCommand().execute();
//异步调用，返回 Future 对象。内部通过 toObservable().toBlocking().toFuture() 实现
Future<T> asyn_result = new HelloWorldCommand().queue();

// HystrixObservableCommand 支持两种调用方法
observe(); // 返回对应的 Observable 对象，oberve() 内部通过 toObservable().subscribe(subject) 实现，调用时就开始执行对应的命令
toObservable();// 返回对应的 Observable 对象，需要执行 subscrible() 方法，对应的指令才会执行。
```
## 3）toObservable() 方法分析
    toObservable() 方法在 AbstractCommand 中。下面代码只截取主要逻辑代码块
```
//通过订阅回调异步执行 command
public Observable<R> toObservable(){
    // this 是 Command 的实例引用
    final AbstractCommand<R> _cmd = this;
    
    final Func0<Observable<R>> applyHystrixSemantics = new Func0<Observable<R>>() {
        @Override
        public Observable<R> call() {
            //状态为未订阅执行
            if (commandState.get().equals(CommandState.UNSUBSCRIBED)) {
                //never() 创建一个不发射数据也不终止的 Observable。重要
                return Observable.never();
            }
            return applyHystrixSemantics(_cmd);
        };
    
    final Func1<R, R> wrapWithAllOnNextHooks = new Func1<R, R>() {
        public R call(R r) {
            R afterFirstApplication = r;
            afterFirstApplication = executionHook.onComplete(_cmd, r);
            return executionHook.onEmit(_cmd, afterFirstApplication);
        }
    };

    // defer() 只有在观察者订阅它时，才使用 Observable 工厂方法生成一个 Observable。每个订阅者都会产生一个新的 Obervable的。
    return Observable.defer(new Func0<Observable<R>>() {
        @Override
        public Observable<R> call(){
            if (requestCacheEnabled) {
                // requestCacheEnabled 开关判断。图中第3步
                if (null != fromCache){
                    return 缓存;
                }
            }
            //map操作符对原始Observable发射的每一项数据应用一个你选择的函数，然后返回一个发射这些结果的Observable。
            Observable<R> hystrixObservable = Observable.defer(applyHystrixSemantics).map(wrapWithAllOnNextHooks);
            return hystrixObservable
                    //doOnTerminate() 订阅即将被终止前执行，无论正常终止还是异常终止
                    .doOnTerminate(terminateCommandCleanup)
                    //doOnUnsubscribe() 取消订阅时监听
                    .doOnUnsubscribe(unsubscribeCommandCleanup)
                    //正常终止时监听
                    .doOnCompleted(fireOnCompletedHook); 
            }
        });
    };
}
```
```
//方法 applyHystrixSemantics() 主要逻辑
private Observable<R> applyHystrixSemantics(final AbstractCommand<R> _cmd){
    // 熔断器判断，允许则创建 Observable 逻辑，不允许则直接拒绝，进行错误处理
    if (circuitBreaker.allowRequest()){
        final TryableSemaphore executionSemaphore = getExecutionSemaphore();//判断是否是信号量隔离
        return executeCommandAndObserve(_cmd)  // Observable run() 执行
                .doOnError(markExceptionThrown) //doOnError() 出错后执行监听
                .doOnTerminate(singleSemaphoreRelease)  //doOnTerminate() 订阅即将被终止前执行，无论正常终止还是异常终止
                .doOnUnsubscribe(singleSemaphoreRelease);  //doOnUnsubscribe() 取消订阅时监听
    } else {
        // 不允许，直接拒绝
        return handleShortCircuitViaFallback();
    }
}
```
```
// 方法 executeCommandAndObserve() 主要逻辑。command run() 的装饰方法
private Observable<R> executeCommandAndObserve(final AbstractCommand<R> _cmd){
    Observable<R> execution;
    // 是否支持超时机制
    if (properties.executionTimeoutEnabled().get()){
        execution = executeCommandWithSpecifiedIsolation(_cmd) // 指定隔离方式执行 command run() 方法
                .lift(new HystrixObservableTimeoutOperator<R>(_cmd)); // new Observable.lift(Operator) 返回新的 Obervable 对象，负责接受原始的 Observable 发出的事件，处理后发送给 Subscriber。一种代理机制，通过事件拦截和处理 实现事件序列的变化。
    } else {
        execution = executeCommandWithSpecifiedIsolation(_cmd);
    } 
    
    return execution
            .doOnNext(markEmits)  //输出前执行操作
            .doOnCompleted(markOnCompleted)  //正常终止时监听
            .onErrorResumeNext(handleFallback) // 遇到错误执行 handleFallback
            .doOnEach(setRequestContext);  //发生完一个 Observable 执行。没发射一次执行一次。
}
```
请求隔离方式：
* 信号量隔离：默认每个key，最大同时处理10个请求，会直接在当前线程中生成主题对象立即执行。创建额外的线程，即不会有创建线程的开销，比较适合短时长的任务，比如在本地的请求。当达到最大请求数后，不能接受任何请求，直接进入错误处理流程。
* 线程隔离：默认每个key最大10个线程,使用线程池执行任务。线程隔离适合耗时任务。达到最大请求数后，请求直接进入请求队列，超时后才进入错误处理流程。
```
//指定隔离方式执行 command run() 方法
private Observable<R> executeCommandWithSpecifiedIsolation(final AbstractCommand<R> _cmd){
    if (properties.executionIsolationStrategy().get() == ExecutionIsolationStrategy.THREAD){
        //线程隔离
        return Observable.defer(new Func0<Observable<R>>() {
            public Observable<R> call(){
                //线程开始时执行。这里校验 _cmd instanceof HystrixCommand，并将AbstractCommand强制转换为HystrixCommand
                executionHook.onThreadStart(_cmd); 
                //command run() 方法前执行。这里校验 _cmd instanceof HystrixCommand，并将AbstractCommand强制转换为HystrixCommand
                executionHook.onRunStart(_cmd);
                executionHook.onExecutionStart(_cmd);//用户自定义方法前执行
                return getUserExecutionObservable(_cmd);//获取用户Command 实例run方法执行结果
            }
        })
        // subscribeOn() 指定 subscribe() 发生线程，即 Observable.OnSubscribe 被激活所处的线程，叫时间产生的线程
        // 
        .subscribeOn(threadPool.getScheduler(new Func0<Boolean>() {
            public Boolean call() {
                return properties.executionIsolationThreadInterruptOnTimeout().get() && _cmd.isCommandTimedOut.get() == TimedOutStatus.TIMED_OUT;
            }
        });
    } else {
        // 信号量隔离
        return Observable.defer(new Func0<Observable<R>>(){
            metrics.markCommandStart(commandKey, threadPoolKey, ExecutionIsolationStrategy.SEMAPHORE);            
            endCurrentThreadExecutingCommand = Hystrix.startCurrentThreadExecutingCommand(getCommandKey());
            return getUserExecutionObservable(_cmd);//获取用户Command 实例run方法执行结果
        });
    }
}
```
```
// 线程池隔离，线程获取方法
static class HystrixThreadPoolDefault implements HystrixThreadPool{
    public Scheduler getScheduler(Func0<Boolean> shouldInterruptThread){
        touchConfig(); //HystrixThreadPoolProperties 和 HystrixThreadPool 参数校验
        return new HystrixContextScheduler(HystrixPlugins.getInstance().getConcurrencyStrategy(), this, shouldInterruptThread);
    }
}
```
注：在不指定线程的情况下， RxJava 遵循的是线程不变的原则，即：在哪个线程调用 subscribe()，就在哪个线程生产事件；在哪个线程生产事件，就在哪个线程消费事件。指定方法是：
* subscribeOn(): 指定 subscribe() 所发生的线程，即 Observable.OnSubscribe 被激活时所处的线程。或者叫做事件产生的线程。
* observeOn(): 指定 Subscriber 所运行在的线程。或者叫做事件消费的线程。
RxJava 内置Scheduler（调度器）:
* Schedulers.immediate(): 直接在当前线程运行，相当于不指定线程。这是默认的 Scheduler。
* Schedulers.newThread(): 总是启用新线程，并在新线程执行操作。
* Schedulers.io(): I/O 操作（读写文件、读写数据库、网络信息交互等）所使用的 Scheduler。行为模式和 newThread() 差不多，区别在于 io() 的内部实现是是用一个无数量上限的线程池，可以重用空闲的线程，因此多数情况下 io() 比 newThread() 更有效率。不要把计算工作放在 io() 中，可以避免创建不必要的线程。
* Schedulers.computation(): 计算所使用的 Scheduler。这个计算指的是 CPU 密集型计算，即不会被 I/O 等操作限制性能的操作，例如图形的计算。这个 Scheduler 使用的固定的线程池，大小为 CPU 核数。不要把 I/O 操作放在 computation() 中，否则 I/O 操作的等待时间会浪费 CPU。
```
//获取用户Command 实例run方法执行 Observable
private Observable<R> getUserExecutionObservable(final AbstractCommand<R> _cmd) {
    Observable<R> userObservable = getExecutionObservable(); //执行用户 command run 方法
    return userObservable
        .lift(new ExecutionHookApplication(_cmd)) // ?
        .lift(new DeprecatedOnRunHookApplication(_cmd)); // ？
}
```
```
// 获取执行 Observable
final protected Observable<R> getExecutionObservable(){
    return Observable.defer(new Func0<Observable<R>>(){
        public Observable<R> call() {
            try {
                return Observable.just(run()); //执行用户 command run 方法
            } catch (Throwable ex) {
                return Observable.error(ex);  //异常
            }
        }
    }).doOnSubscribe(new Action0() {
        //保存当前执行 用户Command的线程，用于得到订阅取消线程
        executionThread.set(Thread.currentThread());
    })
}
```
# 4、RequestCache 实现（待更新）
    支持缓存，hystrix将真实的主题对象转换成支持缓存的主题对象。记录需要发送主题的观察者的数量，没发送一个消息，该数值减一，直到改数值变为0，才会真实unsubscribe()原始的主题对象。


# 5、合并请求（待更新）
    命令调用合并允许多个请求合并到一个线程/信号下批量执行。
```
public class CollapserCommand extends HystrixCollapser<List<String>, String, Integer> {
    private final Integer key;

    public CollapserCommand(Integer key) {
        this.key = key;
    }

    @Override
    public Integer getRequestArgument() {
        return key;
    }

    @Override
    protected HystrixCommand<List<String>> createCommand(Collection<CollapsedRequest<String, Integer>> requests) {
        //创建返回command对象  
        return new BatchCommand(requests);
    }

    @Override
    protected void mapResponseToRequests(List<String> batchResponse,
                                         Collection<CollapsedRequest<String, Integer>> collapsedRequests) {
        int count = 1;

        for (CollapsedRequest<String, Integer> request : collapsedRequests) {
            //手动匹配请求和响应
            request.setResponse(batchResponse.get(count++));
        }
    }

    private static final class BatchCommand extends HystrixCommand<List<String>> {
        private final Collection<CollapsedRequest<String, Integer>> requests;

        public BatchCommand(Collection<CollapsedRequest<String, Integer>> requests) {
            super(Setter.withGroupKey(HystrixCommandGroupKey.Factory.asKey("ExampleGroup"))
                    .andCommandKey(HystrixCommandKey.Factory.asKey("GetValueForKey")));
            this.requests = requests;
        }

        @Override
        protected List<String> run() throws Exception {
            ArrayList<String> response = new ArrayList<String>();
            for (CollapsedRequest<String, Integer> request : requests) {
                response.add("ValueForKey: " + request.getArgument());
            }
            return response;
        }
    }
}
```
# 6、Circuit Breaker（待更新）
![Circuit Breaker](https://github.com/chen458/open-source-demo/blob/master/hystrix-demo/src/main/resources/static/image/CircuitBreaker.jpg)

# 7、Reference
https://github.com/ReactiveX/RxJava
https://rxjava.yuxingxin.com/
http://gank.io/post/560e15be2dca930e00da1083
http://blog.csdn.net/nicolelili1/article/category/6331499
http://www.jianshu.com/p/845549ac4623
https://github.com/Netflix/Hystrix
http://www.cnblogs.com/dragonfei/p/6295224.html
http://www.sczyh30.com/posts/Microservice/netflix-hystrix-how-it-works-summary/
http://hot66hot.iteye.com/blog/2155036