package com.noServerAssembly.as1.enums;

import lombok.Getter;
import lombok.ToString;

@Getter
@ToString
public enum TargetEnum {
    CONSUME("消息消费方"),
    PROVIDE("消息生成方");
    private String type;
    TargetEnum(String type) {
        this.type = type;
    }
}
