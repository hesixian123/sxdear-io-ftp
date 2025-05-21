package com.sxdear.io.ftp.bean;

/**
 * 事务包装接口
 */
public interface ITransaction {

    @FunctionalInterface
    interface LambdaExpression {
        void accept();
    }
}
