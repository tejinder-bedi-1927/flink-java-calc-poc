package com.example.core.common;

import lombok.Getter;
import org.apache.commons.lang3.StringUtils;

@Getter
public enum EffectiveStatus {
    ACTIVE("A"), INACTIVE("I");
    private final String status;

    private EffectiveStatus(String status) {
        this.status = status;
    }

    public static EffectiveStatus findByCode(String code) {
        for (EffectiveStatus es : EffectiveStatus.values()) {
            if (StringUtils.equals(es.status, code)) {
                return es;
            }
        }
        return null;
    }
}
