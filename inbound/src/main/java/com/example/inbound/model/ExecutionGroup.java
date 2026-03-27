package com.example.inbound.model;

import com.example.core.common.EffectiveStatus;
import com.example.core.common.RunType;
import com.example.inbound.common.LayoutType;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.io.Serial;
import java.io.Serializable;
import java.util.Map;
import java.util.Set;

@Getter
@Setter
@NoArgsConstructor
public class ExecutionGroup implements Serializable {
    @Serial
    private static final long serialVersionUID = 1L;
    private String executionGroup;
    private String processor;
    private Map<String, String> processorOptions;

    private String fileId;
    private String fileName;
    private CSI csi;
    private LayoutType layoutType;
    private Set<RunType> runTypeSet;
    @JsonDeserialize(using = ProductTypeParser.class)
    private ProductType productType;
    @JsonDeserialize(using = AggregationSourceTypeParser.class)
    private AggregationSourceType aggregationSourceType;
    @JsonDeserialize(using = PriorityParser.class)
    private Priority priority;
    @JsonDeserialize(using = OriginationCodeParser.class)
    private OriginationCode originationCode;
    private EffectiveStatus effectiveStatus;

    @Getter
    public enum CSI {
        CSI_752("752"),
        CSI_8831("8831"),
        CSI_34942("34942"),
        CSI_40015("40015"),
        CSI_147201("147201"),
        CSI_154433("154433"),
        CSI_163186("163186"),
        CSI_153312("153312"),
        CSI_9990("9990"),
        CSI_227("227"),
        CSI_33881("33881"),
        CSI_160760("160760"),
        CSI_33476("33476"),
        CSI_49076("49076"),
        CSI_50317("50317"),
        CSI_31071("31071"),
        CSI_132("132"),
        CSI_4471("4471"),
        CSI_168282("168282"),
        CSI_165637("165637"),
        CSI_146380("146380"),
        CSI_31750("31750"),
        CSI_161602("161602"),
        CSI_150744("150744");

        private final String code;

        CSI(String code) {
            this.code = code;
        }

    }

    @Getter
    public enum OriginationCode {
        CA("ca"),
        US("us");

        private final String code;

        OriginationCode(String code) {
            this.code = code;
        }

        public static OriginationCode findByCode(String code) {
            for (OriginationCode originationCode : OriginationCode.values()) {
                if (StringUtils.equals(originationCode.getCode(), code)) {
                    return originationCode;
                }
            }
            return null;
        }
    }

    @Getter
    public enum Priority {
        P1("1"),
        P2("2"),
        P3("3"),
        P4("4"),
        NA("na");

        private final String code;

        Priority(String code) {
            this.code = code;
        }

        public static Priority findByCode(String code) {
            for (Priority priority : Priority.values()) {
                if (StringUtils.equals(priority.name(), code)) {
                    return priority;
                }
            }
            return null;
        }
    }

    public enum AggregationSourceType {
        AQUA, BR, CC, FAS, SFT, NA;

        public static AggregationSourceType findByCode(String code) {
            for (AggregationSourceType aggregationSourceType : AggregationSourceType.values()) {
                if (StringUtils.equals(aggregationSourceType.name(), code)) {
                    return aggregationSourceType;
                }
            }
            return null;
        }
    }

    public enum ProductType {
        BBK, SFT;

        public static ProductType findByCode(String code) {
            for (ProductType productType : ProductType.values()) {
                if (StringUtils.equals(productType.name(), code)) {
                    return productType;
                }
            }
            return null;
        }
    }

    public static class AggregationSourceTypeParser extends JsonDeserializer<AggregationSourceType> {
        @Override
        public AggregationSourceType deserialize(JsonParser jsonParser, DeserializationContext deserializationContext) throws IOException {
            return AggregationSourceType.findByCode(jsonParser.getText());
        }
    }

    public static class ProductTypeParser extends JsonDeserializer<ProductType> {
        @Override
        public ProductType deserialize(JsonParser jsonParser, DeserializationContext deserializationContext) throws IOException {
            return ProductType.findByCode(jsonParser.getText());
        }
    }

    public static class OriginationCodeParser extends JsonDeserializer<OriginationCode> {
        @Override
        public OriginationCode deserialize(JsonParser jsonParser, DeserializationContext deserializationContext) throws IOException {
            return OriginationCode.findByCode(jsonParser.getText());
        }
    }

    public static class PriorityParser extends JsonDeserializer<Priority> {
        @Override
        public Priority deserialize(JsonParser jsonParser, DeserializationContext deserializationContext) throws IOException {
            return Priority.findByCode(jsonParser.getText());
        }
    }
}
