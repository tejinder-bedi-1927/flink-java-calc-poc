package com.example.core.common;

import lombok.Getter;

@Getter
public enum FileFormat {
    CSV("csv"),

    GZIP("gz");

    private final String format;

    FileFormat(String format) {
        this.format = format;
    }
}
