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
       if (!sentinelWebInterceptorOptional.isPresent()) {
          return;
       }
       //SentinelWebInterceptor 加入filter
       SentinelProperties.Filter filterConfig = properties.getFilter();
       registry.addInterceptor(sentinelWebInterceptorOptional.get())
             .order(filterConfig.getOrder())
             .addPathPatterns(filterConfig.getUrlPatterns());
       log.info(
             "[Sentinel Starter] register SentinelWebInterceptor with urlPatterns: {}.",
             filterConfig.getUrlPatterns());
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