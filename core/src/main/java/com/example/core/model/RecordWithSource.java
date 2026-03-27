package com.example.core.model;

import lombok.*;

import java.io.Serializable;

@Setter
@Getter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class RecordWithSource<T> implements Serializable {
    private static final long serialVersionUID = 1L;
    private T record;
    private String sourceName;
}
