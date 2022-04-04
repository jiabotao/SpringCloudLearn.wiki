# spring-cloud-starter-alibaba-sentinel.jar代码链
## 在AutoConfiguration中主要做了两件事
1. 新建sentinelWebInterceptor
2. 将sentinelWebInterceptor添加到filter中
``` Java
package com.alibaba.cloud.sentinel;
public class SentinelWebAutoConfiguration implements WebMvcConfigurer {
    @Autowired
    private Optional<SentinelWebInterceptor> sentinelWebInterceptorOptional;
    @Override
    public void addInterceptors(InterceptorRegistry registry) {
       //SentinelWebInterceptor 加入filter
       SentinelProperties.Filter filterConfig = properties.getFilter();
       registry.addInterceptor(sentinelWebInterceptorOptional.get())
             .order(filterConfig.getOrder())
             .addPathPatterns(filterConfig.getUrlPatterns());
       log.info(balabala)
       //log打印：[Sentinel Starter] register SentinelWebInterceptor with urlPatterns: [/**].      
    }
    @Bean
    @ConditionalOnProperty(name = "spring.cloud.sentinel.filter.enabled",matchIfMissing = true)
    public SentinelWebInterceptor sentinelWebInterceptor(SentinelWebMvcConfig sentinelWebMvcConfig) {
        //这里做了一个SentinelWebInterceptor
        return new SentinelWebInterceptor(sentinelWebMvcConfig);
    }
}
```
## SentinelWebInterceptor继承自AbstractSentinelInterceptor
AbstractSentinelInterceptor主要做2件事
1. 进入规则计算
2. 处理规则产生的特定异常
``` Java
package com.alibaba.csp.sentinel.adapter.spring.webmvc;
    
public abstract class AbstractSentinelInterceptor implements HandlerInterceptor {
    
    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler)
        throws Exception {
        try {
            String resourceName = getResourceName(request);
            String origin = parseOrigin(request);
            String contextName = getContextName(request);
            ContextUtil.enter(contextName, origin);
            //此处进入规则计算主流程
            Entry entry = SphU.entry(resourceName, ResourceTypeConstants.COMMON_WEB, EntryType.IN);
            request.setAttribute(baseWebMvcConfig.getRequestAttributeName(), entry);
            return true;
        } catch (BlockException e) {
            //balabala
        }
    }
    
    handleBlockException(){
        //处理限流产生的特定异常    
    }
}
```
## 跟进com.alibaba.csp.sentinel.entry至com.alibaba.csp.sentinel.entryWithPriority
``` Java
package com.alibaba.csp.sentinel;

public class CtSph implements Sph {
    @Override
    public Entry entryWithType(String name, int resourceType, EntryType entryType, int count, Object[] args)
        throws BlockException {
        return entryWithType(name, resourceType, entryType, count, false, args);
    }
    //改变参数继续调用
    @Override
    public Entry entryWithType(String name, int resourceType, EntryType entryType, int count, boolean prioritized,
                               Object[] args) throws BlockException {
        StringResourceWrapper resource = new StringResourceWrapper(name, entryType, resourceType);
        return entryWithPriority(resource, count, prioritized, args);
    }
    
    private Entry entryWithPriority(ResourceWrapper resourceWrapper, int count, boolean prioritized, Object... args)
    throws BlockException {
        Context context = ContextUtil.getContext();
        if (context是空的或者内开启该功能) {
            return new CtEntry(resourceWrapper, null, context);
        }
        //此处新建各种指责链
        ProcessorSlot<Object> chain = lookProcessChain(resourceWrapper);
        Entry e = new CtEntry(resourceWrapper, chain, context);
        try {
            //chain中计算各种规则
            chain.entry(context, resourceWrapper, null, count, prioritized, args);
        } catch (BlockException e1) {
        } 
        return e;
    }
}
```
## 由chain.entry方法进入指责链进行规则计算
``` Java
package com.alibaba.csp.sentinel.slots.block.flow;
@SpiOrder(-2000)
public class FlowSlot extends AbstractLinkedProcessorSlot<DefaultNode> {
    private final FlowRuleChecker checker;
    public FlowSlot() {
        this(new FlowRuleChecker());
    }
    
    @Override
    public void entry(Context context, ResourceWrapper resourceWrapper, DefaultNode node, int count,
                      boolean prioritized, Object... args) throws Throwable {
        checkFlow(resourceWrapper, context, node, count, prioritized);
    
        fireEntry(context, resourceWrapper, node, count, prioritized, args);
    }
    
    void checkFlow(ResourceWrapper resource, Context context, DefaultNode node, int count, boolean prioritized)
        throws BlockException {
        checker.checkFlow(ruleProvider, resource, context, node, count, prioritized);
    }
}
```
## 跟进FlowRuleChecker查看具体计算过程
``` Java
public class FlowRuleChecker {
    public void checkFlow(Function<String, Collection<FlowRule>> ruleProvider, ResourceWrapper resource,
                      Context context, DefaultNode node, int count, boolean prioritized) throws BlockException {
        if (ruleProvider == null || resource == null) {
            return;
        }
        Collection<FlowRule> rules = ruleProvider.apply(resource.getName());
        if (rules != null) {
            for (FlowRule rule : rules) {
                //canPassCheck这里限流
                if (!canPassCheck(rule, context, node, count, prioritized)) {
                    throw new FlowException(rule.getLimitApp(), rule);
                    //此处产生限流异常交给AbstractSentinelInterceptor处理返回打印log等
                }
            }
        }
    }
}
```
## 上述代码canPassCheck进行核心计算
# 总结 
## 1. 普通Web版Sentinel通过注册Filter限流
## 2. 限流产生特定异常通过AbstractSentinelInterceptor捕获
## 3. AbstractSentinelInterceptor 通过preHandle进入各种chain entry到各种 规则，不仅限于FlowSlot限流操作


