package com.noServerAssembly.as1.enums;


import lombok.Getter;
import lombok.ToString;

/**
 * 项目名称: pay_core
 *
 * @ClassName ConfirmTypeEnum
 * @Description
 * @Author renBo renbo@chinasofti.com
 * @Date 2022/4/28 10:53
 */
@Getter
@ToString
public enum  ConfirmTypeEnum {
    CORRELATED("CORRELATED"),
    NONE("NONE"),
    SIMPLE("SIMPLE");
    private String type;
    ConfirmTypeEnum(String type) {
        this.type = type;
    }
}