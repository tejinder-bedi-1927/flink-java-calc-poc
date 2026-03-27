package com.example.core.util;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.core.io.Resource;

import java.io.File;
import java.io.IOException;

import static com.example.core.common.Constants.JSON_OBJECT_MAPPER;

public class JsonUtil {
    private static final ObjectMapper objectMapper = JSON_OBJECT_MAPPER;

    public static <A> A fromJsonResource(Resource jsonFile, Class<A> clazz) throws IOException {
        return objectMapper.readValue(jsonFile.getURL(), clazz);
    }

    public static <A> A fromJsonFile(File jsonFile, Class<A> clazz) throws IOException {
        return objectMapper.readValue(jsonFile, clazz);
    }

    public static <A> A fromJsonFile(String jsonFilePath, String jsonFileName, TypeReference<A> typeReference) throws IOException {
        return objectMapper.readValue(JsonUtil.class.getResourceAsStream("/" + jsonFilePath + "/" + jsonFileName), typeReference);
    }

    public static <A> A fromJsonFile(String jsonFileName, TypeReference<A> typeReference) throws IOException {
        return objectMapper.readValue(JsonUtil.class.getResourceAsStream("/" + jsonFileName), typeReference);
    }

    public static <A> A fromJsonString(String jsonStr, Class<A> clazz) throws IOException {
        return objectMapper.readValue(jsonStr, clazz);
    }

    public static <T> String toJson(T object) throws IOException {
        return objectMapper.writeValueAsString(object);
    }
}
