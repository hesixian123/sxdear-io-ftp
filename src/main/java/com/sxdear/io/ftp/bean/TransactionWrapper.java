package com.sxdear.io.ftp.bean;

import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.function.Supplier;

/**
 * 事务包装器 <br>
 * spring 事务的实现是 aop 代理实现的，事务方法调用本类中的其他事务方法，事务将不会生效 <br>
 * 使用外部事务包装器实现事务代理
 */
public class TransactionWrapper implements ITransaction {

    /**
     * 如果当前存在事务，则加入该事务；如果当前没有事务，则创建一个新的事务。
     * @param supplier 执行函数
     * @return 执行结果
     * @param <T> 结果类型
     */
    @Transactional(propagation = Propagation.REQUIRED)
    public <T> T required(Supplier<T> supplier) {
        return supplier.get();
    }

    /**
     * 总是创建一个新的事务，如果当前存在事务，则将当前事务挂起。
     * @param supplier 执行函数
     * @return 执行结果
     * @param <T> 结果类型
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public <T> T requiredNew(Supplier<T> supplier) {
        return supplier.get();
    }

    /**
     * 如果当前存在事务，则加入该事务；如果当前没有事务，则以非事务的方式执行。
     * @param supplier 执行函数
     * @return 执行结果
     * @param <T> 结果类型
     */
    @Transactional(propagation = Propagation.SUPPORTS)
    public <T> T supports(Supplier<T> supplier) {
        return supplier.get();
    }

    /**
     * 以非事务方式执行操作，如果当前存在事务，则将当前事务挂起。
     * @param supplier 执行函数
     * @return 执行结果
     * @param <T> 结果类型
     */
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public <T> T notSupported(Supplier<T> supplier) {
        return supplier.get();
    }


    /**
     * 如果当前存在事务，则加入该事务；如果当前没有事务，则抛出异常 {@link IllegalTransactionStateException}
     * @param supplier 执行函数
     * @return 执行结果
     * @param <T> 结果类型
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public <T> T mandatory(Supplier<T> supplier) {
        return supplier.get();
    }


    /**
     * 以非事务方式执行操作，如果当前存在事务，则抛出异常 {@link IllegalTransactionStateException}
     * @param supplier 执行函数
     * @return 执行结果
     * @param <T> 结果类型
     */
    @Transactional(propagation = Propagation.NEVER)
    public <T> T never(Supplier<T> supplier) {
        return supplier.get();
    }


    /**
     * 如果当前存在事务，则在嵌套事务中执行；如果当前没有事务，则创建一个新的事务。
     * @param supplier 执行函数
     * @return 执行结果
     * @param <T> 结果类型
     */
    @Transactional(propagation = Propagation.NESTED)
    public <T> T nested(Supplier<T> supplier) {
        return supplier.get();
    }


    /**
     * 如果当前存在事务，则加入该事务；如果当前没有事务，则创建一个新的事务。
     * @param lambdaExpression 执行函数
     */
    @Transactional(propagation = Propagation.REQUIRED)
    public void required(LambdaExpression lambdaExpression) {
        lambdaExpression.accept();
    }

    /**
     * 总是创建一个新的事务，如果当前存在事务，则将当前事务挂起。
     * @param lambdaExpression 执行函数
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void requiredNew(LambdaExpression lambdaExpression) {
        lambdaExpression.accept();
    }


    /**
     * 如果当前存在事务，则加入该事务；如果当前没有事务，则以非事务的方式执行。
     * @param lambdaExpression 执行函数
     */
    @Transactional(propagation = Propagation.SUPPORTS)
    public void supports(LambdaExpression lambdaExpression) {
        lambdaExpression.accept();
    }


    /**
     * 以非事务方式执行操作，如果当前存在事务，则将当前事务挂起。
     * @param lambdaExpression 执行函数
     */
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public void notSupported(LambdaExpression lambdaExpression) {
        lambdaExpression.accept();
    }


    /**
     * 如果当前存在事务，则加入该事务；如果当前没有事务，则抛出异常 {@link IllegalTransactionStateException}
     * @param lambdaExpression 执行函数
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void mandatory(LambdaExpression lambdaExpression) {
        lambdaExpression.accept();
    }


    /**
     * 以非事务方式执行操作，如果当前存在事务，则抛出异常 {@link IllegalTransactionStateException}
     * @param lambdaExpression 执行函数
     */
    @Transactional(propagation = Propagation.NEVER)
    public void never(LambdaExpression lambdaExpression) {
        lambdaExpression.accept();
    }


    /**
     * 如果当前存在事务，则在嵌套事务中执行；如果当前没有事务，则创建一个新的事务。
     * @param lambdaExpression 执行函数
     */
    @Transactional(propagation = Propagation.NESTED)
    public void nested(LambdaExpression lambdaExpression) {
        lambdaExpression.accept();
    }

}
