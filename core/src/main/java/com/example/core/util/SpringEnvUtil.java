package com.example.core.util;

import org.springframework.context.EnvironmentAware;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

@Component
public class SpringEnvUtil implements EnvironmentAware {
    private static Environment env;

    @Override
    public void setEnvironment(org.springframework.core.env.Environment environment) {
        env = environment;
    }

    public String getProperty(String key) {
        return env != null ? env.getProperty(key) : null;
    }

    public String getProperty(String key, String defaultValue) {
        return env != null ? env.getProperty(key, defaultValue) : null;
    }

    public <T> T getProperty(String key, Class<T> targetType) {
        return env != null ? env.getProperty(key, targetType) : null;
    }

    public <T> T getProperty(String key, Class<T> targetType, T defaultValue) {
        return env != null ? env.getProperty(key, targetType, defaultValue) : null;
    }

    public boolean containsProperty(String key) {
        return env != null && env.containsProperty(key);
    }

    public boolean isLocal(){
        return "local".equalsIgnoreCase(getProperty("spring.profiles.actie"));
    }

    public boolean isTest(){
        return "test".equalsIgnoreCase(getProperty("spring.profiles.actie"));
    }

    public boolean isRemote(){
        return "remote".equalsIgnoreCase(getProperty("spring.profiles.actie"));
    }

    public boolean isLocalOrTestOrRemote(){
        return isLocal() || isTest() || isRemote();
    }

}
