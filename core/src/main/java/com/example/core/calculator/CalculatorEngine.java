package com.example.core.calculator;

import java.util.*;

public class CalculatorEngine<I, O> {

    private final Map<String, FieldInfo> registry;

    private record FieldInfo(java.lang.reflect.Field field,
                             Calculator<?, ?> calculator) {
    }

    private class EngineContext<I> implements CalculatorContext<I> {

        private final I input;
        private final Map<String, Object> cache = new HashMap<>();
        private final Set<String> currentlyComputing = new HashSet<>();
        private final O output;

        EngineContext(I input, O output) {
            this.input = input;
            this.output = output;
        }

        @Override
        public I getInput() {
            return input;
        }

        @Override
        public <T> T get(String attributeName, Class<T> type) {
            try {
                return computeInternal(
                        attributeName,
                        this,
                        registry.get(attributeName).calculator
                );
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public <R> R get(Class<? extends Calculator<I, R>> calculatorClass) {
            String key = calculatorClass.getName();
            try {
                return computeInternal(
                        key,
                        this,
                        calculatorClass
                                .getDeclaredConstructor()
                                .newInstance()
                );
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    public CalculatorEngine(Class<I> inputClass, Class<O> outputClass) {
        this.registry = this.interospect(inputClass, outputClass, new HashMap<>());
    }


    public CalculatorEngine(Class<I> inputClass, Class<O> outputClass, Map<String, Calculator<?, ?>> registry) {
        this.registry = this.interospect(inputClass, outputClass, registry);
    }

    private Map<String, FieldInfo> interospect(
            Class<?> inputClazz,
            Class<?> outputClazz,
            Map<String, Calculator<?, ?>> customRegistry) {

        Map<String, FieldInfo> map = new HashMap<>();

        for (java.lang.reflect.Field field : outputClazz.getDeclaredFields()) {
            try {
                field.setAccessible(true);

                if (customRegistry.size() > 0) {
                    Calculator<?, ?> calculatorInst =
                            customRegistry.get(field.getName());

                    if (calculatorInst != null) {
                        map.put(field.getName(),
                                new FieldInfo(field,
                                        getCalculator(inputClazz, field, calculatorInst)));
                    } else {
                        map.put(field.getName(),
                                new FieldInfo(field, null));
                    }
                } else {
                    CalculatedBy ann =
                            field.getAnnotation(CalculatedBy.class);

                    if (ann != null) {
                        map.put(field.getName(),
                                new FieldInfo(
                                        field,
                                        getCalculator(
                                                inputClazz,
                                                field,
                                                ann.calculator()
                                                        .getDeclaredConstructor()
                                                        .newInstance())));
                    } else {
                        map.put(field.getName(),
                                new FieldInfo(field, null));
                    }
                }
            } catch (Exception e) {
                throw new RuntimeException(
                        "Failed to bind calculator to field: "
                                + field.getName(), e);
            }
        }
        return map;
    }

    private Calculator<?, ?> getCalculator(
            Class<?> inputClazz,
            java.lang.reflect.Field field,
            Calculator<?, ?> calculator) throws Exception {

        java.lang.reflect.Type[] genericInterfaces =
                calculator.getClass().getGenericInterfaces();

        java.lang.reflect.Type attributeCalculatorInterface = null;

        for (java.lang.reflect.Type type : genericInterfaces) {
            if (type instanceof java.lang.reflect.ParameterizedType paramType) {
                if (Calculator.class.equals(paramType.getRawType())) {
                    attributeCalculatorInterface = type;
                    break;
                }
            }
        }

        if (attributeCalculatorInterface != null) {
            java.lang.reflect.Type[] typeArgs =
                    ((java.lang.reflect.ParameterizedType)
                            attributeCalculatorInterface)
                            .getActualTypeArguments();

            if (!typeArgs[0].getTypeName()
                    .equals(inputClazz.getTypeName())) {
                throw new IllegalStateException(
                        "Type mismatch: Input class is "
                                + inputClazz.getSimpleName()
                                + " but Calculator expects "
                                + typeArgs[0].getTypeName());
            }

            // Get the expected return type from generics
            Class<?> expectedReturnType;
            if (typeArgs[1] instanceof Class<?> cls) {
                expectedReturnType = cls;
            } else if (typeArgs[1] instanceof java.lang.reflect.ParameterizedType pt) {
                expectedReturnType = (Class<?>) pt.getRawType();
            } else {
                throw new IllegalStateException("Unsupported return type: " + typeArgs[1]);
            }

            if (!field.getType().isAssignableFrom(expectedReturnType)) {
                throw new IllegalStateException(
                        "Type mismatch. Field "
                                + field.getName()
                                + " expects "
                                + field.getType().getSimpleName()
                                + " but calculator returns "
                                + expectedReturnType.getSimpleName());
            }
        } else {
            // Fallback to method return type if no generics
            Class<?> applyReturnType =
                    Arrays.stream(calculator.getClass().getMethods())
                            .filter(m -> m.getName().equals("apply"))
                            .findFirst()
                            .orElseThrow(() ->
                                    new IllegalStateException(
                                            "Calculator missing apply()"))
                            .getReturnType();

            if (!field.getType().isAssignableFrom(applyReturnType)) {
                throw new IllegalStateException(
                        "Type mismatch. Field "
                                + field.getName()
                                + " expects "
                                + field.getType().getSimpleName()
                                + " but calculator returns "
                                + applyReturnType.getSimpleName());
            }
        }

        return calculator;
    }

    @SuppressWarnings("unchecked")
    private <T> T computeInternal(
            String key,
            EngineContext context,
            Calculator calculator) throws Exception {

        if (context.currentlyComputing.contains(key)) {
            throw new IllegalStateException(
                    "Circular dependency detected: " + key);
        }

        if (context.cache.containsKey(key)) {
            return (T) context.cache.get(key);
        }

        try {
            context.currentlyComputing.add(key);

            T value;

            if (calculator != null) {
                value = (T) calculator.apply(context);
            } else {
                value = (T) registry.get(key)
                        .field()
                        .get(context.output);
            }

            context.cache.put(key, value);
            return value;

        } finally {
            context.currentlyComputing.remove(key);
        }
    }

    public O compute(I input, O output) {

        EngineContext context = new EngineContext(input, output);

        for (Map.Entry<String, FieldInfo> entry : registry.entrySet()) {

            String attr = entry.getKey();
            FieldInfo cf = entry.getValue();

            try {
                Object value =
                        computeInternal(attr, context, cf.calculator());

                cf.field().set(output, value);

            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        return output;
    }

}