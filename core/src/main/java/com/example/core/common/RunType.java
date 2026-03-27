package com.example.core.common;

import org.apache.commons.lang3.StringUtils;

public enum RunType {
    DAILY, MONTHLY;

    public static RunType findByCode(String code) {
        for (RunType runType : RunType.values()) {
            if (StringUtils.equals(runType.name(), code)) {
                return runType;
            }
        }
        return null;
    }
}
