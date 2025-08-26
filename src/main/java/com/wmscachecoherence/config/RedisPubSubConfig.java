package com.wmscachecoherence.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.data.redis.listener.adapter.MessageListenerAdapter;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.util.concurrent.Executors;

@Configuration
public class RedisPubSubConfig {

    @Bean
    public RedisMessageListenerContainer redisMessageListenerContainer(
            RedisConnectionFactory redisConnectionFactory
            ) {

        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(redisConnectionFactory);

        // 配置任务执行器（处理消息的线程池）
        ThreadPoolTaskExecutor taskExecutor = new ThreadPoolTaskExecutor();
        taskExecutor.setCorePoolSize(5);
        taskExecutor.setMaxPoolSize(10);
        taskExecutor.setQueueCapacity(25);
        taskExecutor.setThreadNamePrefix("redis-listener-");
        taskExecutor.initialize();
        container.setTaskExecutor(taskExecutor);

        // 配置任务调度器（管理订阅的线程池）
        ThreadPoolTaskScheduler taskScheduler = new ThreadPoolTaskScheduler();
        taskScheduler.setPoolSize(5);
        taskScheduler.setThreadNamePrefix("redis-scheduler-");
        taskScheduler.initialize();
        container.setTaskExecutor(taskScheduler);

        // 设置订阅超时时间（毫秒）
        container.setMaxSubscriptionRegistrationWaitingTime(10000);

        // 设置错误处理器
        container.setErrorHandler(throwable -> {
            System.err.println("Redis监听错误: " + throwable.getMessage());
            // 可以添加更复杂的错误处理逻辑
        });

        return container;
    }
}
