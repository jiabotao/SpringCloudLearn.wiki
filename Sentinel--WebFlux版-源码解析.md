# spring-cloud-starter-alibaba-sentinel.jar代码链
``` Java
package com.alibaba.cloud.sentinel;

public class SentinelWebFluxAutoConfiguration {
    @Bean
    @Order(-1)
    @ConditionalOnProperty(name = "spring.cloud.sentinel.filter.enabled",
          matchIfMissing = true)
    public SentinelWebFluxFilter sentinelWebFluxFilter() {
       log.info("[Sentinel Starter] register Sentinel SentinelWebFluxFilter");
       return new SentinelWebFluxFilter();
    }
}
```
# sentinel-reactor-adapter.jar代码链
``` Java
package com.alibaba.csp.sentinel.adapter.spring.webflux;
public class SentinelWebFluxFilter implements WebFilter {
    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String path = exchange.getRequest().getPath().value();
        String finalPath = WebFluxCallbackManager.getUrlCleaner().apply(exchange, path);
        return chain.filter(exchange).transform(buildSentinelTransformer(exchange, finalPath));
    }
    private SentinelReactorTransformer<Void> buildSentinelTransformer(ServerWebExchange exchange, String finalPath) {
    String origin = Optional.ofNullable(WebFluxCallbackManager.getRequestOriginParser())
        .map(f -> f.apply(exchange)).orElse(EMPTY_ORIGIN);
        return new SentinelReactorTransformer<>(new EntryConfig(finalPath, ResourceTypeConstants.COMMON_WEB,
            EntryType.IN, new ContextConfig(finalPath, origin)));
    }
}
```
7,12
``` Java
package com.alibaba.csp.sentinel.adapter.reactor;

public class SentinelReactorTransformer<T> implements Function<Publisher<T>, Publisher<T>> {
    @Override
    public Publisher<T> apply(Publisher<T> publisher) {
        if (publisher instanceof Mono) {
            return new MonoSentinelOperator<>((Mono<T>) publisher, entryConfig);
        }
        if (publisher instanceof Flux) {
            return new FluxSentinelOperator<>((Flux<T>) publisher, entryConfig);
        }
     }
}
```
7
``` Java
package com.alibaba.csp.sentinel.adapter.reactor;
public class MonoSentinelOperator<T> extends MonoOperator<T, T> {
    private final EntryConfig entryConfig;
    public MonoSentinelOperator(Mono<? extends T> source, EntryConfig entryConfig) {
        //赋值entryConfig
    }
    @Override
    public void subscribe(CoreSubscriber<? super T> actual) {
        source.subscribe(new SentinelReactorSubscriber<>(entryConfig, actual, true));
    }
}
```
9
``` Java
package com.alibaba.csp.sentinel.adapter.reactor;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.Disposable;
abstract class InheritableBaseSubscriber<T> implements CoreSubscriber<T>, Subscription, Disposable {
    @Override
    public void onSubscribe(Subscription s) {
        if (Operators.setOnce(S, this, s)) {
            try {
                hookOnSubscribe(s);
            } catch (Throwable throwable) {
                onError(Operators.onOperatorError(s, throwable, currentContext()));
            }
        }
    }
}
```
上接source.subscribe(new SentinelReactorSubscriber<>(entryConfig, actual, true));
``` Java
package com.alibaba.csp.sentinel.adapter.reactor

public class SentinelReactorSubscriber<T> extends InheritableBaseSubscriber<T> {
    @Override
    protected void hookOnSubscribe(Subscription subscription) {
        doWithContextOrCurrent(() -> currentContext().getOrEmpty(SentinelReactorConstants.SENTINEL_CONTEXT_KEY),
            this::entryWhenSubscribed);
    }
    
    public class SentinelReactorSubscriber<T> extends InheritableBaseSubscriber<T> {
        private void entryWhenSubscribed() {
            try {
                    AsyncEntry entry = SphU.asyncEntry(entryConfig.getResourceName(), entryConfig.getResourceType(),
                        entryConfig.getEntryType(), entryConfig.getAcquireCount(), entryConfig.getArgs());
                    this.currentEntry = entry;
                    actual.onSubscribe(this);
                }            
        }
    }
}
```
sentinel-reactor-adapter.jar代码链
sentinel-core.jar代码链上接代码13行SphU.asyncEntry
//sentinel-core.jar
``` Java
package com.alibaba.csp.sentinel;
public class SphU {
    public static AsyncEntry asyncEntry(String name, int resourceType, EntryType trafficType, Object[] args)
        throws BlockException {
        return Env.sph.asyncEntryWithType(name, resourceType, trafficType, 1, false, args);
    }
}
```
接近限流检查
``` Java
package com.alibaba.csp.sentinel;

public class CtSph implements Sph {
    private static volatile Map<ResourceWrapper, ProcessorSlotChain> chainMap
    = new HashMap<ResourceWrapper, ProcessorSlotChain>();
    
    @Override
    public AsyncEntry asyncEntryWithType(String name, int resourceType, EntryType entryType, int count,
                                         boolean prioritized, Object[] args) throws BlockException {
        StringResourceWrapper resource = new StringResourceWrapper(name, entryType, resourceType);
        return asyncEntryWithPriorityInternal(resource, count, prioritized, args);
    }
    
    private AsyncEntry asyncEntryWithPriorityInternal(ResourceWrapper resourceWrapper, int count, boolean prioritized,
                                                  Object... args){
        //这里的context就是接口uri                                              
        Context context = ContextUtil.getContext();
        ProcessorSlot<Object> chain = lookProcessChain(resourceWrapper);
        chain.entry(context, resourceWrapper, null, count, prioritized, args);
        asyncEntry.initAsyncContext();
        asyncEntry.cleanCurrentEntryInLocal();            
    }
    
    ProcessorSlot<Object> lookProcessChain(ResourceWrapper resourceWrapper) {
        ProcessorSlotChain chain = chainMap.get(resourceWrapper);
        //伪代码 加重量级锁 绑定 ResourceWrapper 与 SlotChain
        chain = SlotChainProvider.newSlotChain();
        chainMap.put(resourceWrapper, chain);        
        return chain;
    }
}
```
跟进第11行代码
18行代码加载职责链
19行代码进行核心计算 后续步骤和sevlet模式一样
``` Java
package com.alibaba.csp.sentinel.slotchain;

public final class SlotChainProvider {

    private static volatile SlotChainBuilder slotChainBuilder = null;

    public static ProcessorSlotChain newSlotChain() {
        //伪代码单例创建
        slotChainBuilder = new DefaultSlotChainBuilder();
        return slotChainBuilder.build();
    }
    private SlotChainProvider() {}
}
```

跟进第10行代码
``` Java
package com.alibaba.csp.sentinel.slots;

public class DefaultSlotChainBuilder implements SlotChainBuilder {

    @Override
    public ProcessorSlotChain build() {
        ProcessorSlotChain chain = new DefaultProcessorSlotChain();
        List<ProcessorSlot> sortedSlotList = SpiLoader.loadPrototypeInstanceListSorted(ProcessorSlot.class);
        for (ProcessorSlot slot : sortedSlotList) {
            chain.addLast((AbstractLinkedProcessorSlot<?>) slot);
        }
        return chain;
    }
}
```
上面代码向SlotChain中添加9种Solt
双重单例检查加重量级锁，啧啧啧
