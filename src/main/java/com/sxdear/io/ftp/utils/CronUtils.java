package com.sxdear.io.ftp.utils;

import com.cronutils.builder.CronBuilder;
import com.cronutils.descriptor.CronDescriptor;
import com.cronutils.model.Cron;
import com.cronutils.model.definition.CronDefinition;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.field.expression.FieldExpression;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static com.cronutils.model.CronType.QUARTZ;
import static com.cronutils.model.field.expression.FieldExpressionFactory.*;

@Slf4j
public class CronUtils {

    private CronUtils() {}

    public static final DateTimeFormatter df = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private static final CronDefinition cronDefinition = CronDefinitionBuilder.instanceDefinitionFor(QUARTZ);


    public static String generateScheduledExpression(LocalDateTime localDateTime) {
        Cron quartzBuiltCronExpression = CronBuilder.cron(cronDefinition)
                .withYear(on(localDateTime.getYear()))
                .withMonth(on(localDateTime.getMonthValue()))
                .withDoW(questionMark())
                .withDoM(on(localDateTime.getDayOfMonth()))
                .withHour(on(localDateTime.getHour()))
                .withMinute(on(localDateTime.getMinute()))
                .withSecond(on(localDateTime.getSecond()))
                .instance();
        String expression = quartzBuiltCronExpression.asString();
        cronExpressionGeneratePrint(quartzBuiltCronExpression, expression);
        return expression;
    }


    public static Boolean verifyCronExpression(String expression) {
        CronParser cronParser = new CronParser(cronDefinition);
        try {
            Cron quartzBuiltCronExpression = cronParser.parse(expression);
            String cron = quartzBuiltCronExpression.asString();
            cronExpressionGeneratePrint(quartzBuiltCronExpression, cron);
            return true;
        } catch (RuntimeException e) {
            log.error("cron 表达式无效：{}", expression);
            return false;
        }
    }

    public static String generateSteppedExpression(Integer time, TimeUnit unit) {
        Cron quartzBuiltCronExpression = CronBuilder.cron(cronDefinition)
                .withYear(always())                                                                                         // 年
                .withMonth(always())                                                                                        // 月
                .withDoW(questionMark())                                                                                    // 周
                .withDoM(Objects.equals(TimeUnit.DAYS, unit) ? every(time) : other(TimeUnit.DAYS, unit))                    // 天
                .withHour(Objects.equals(TimeUnit.HOURS, unit) ? every(time) : other(TimeUnit.HOURS, unit))                 // 时
                .withMinute(Objects.equals(TimeUnit.MINUTES, unit) ? every(time) : other(TimeUnit.MINUTES, unit))           // 分
                .withSecond(Objects.equals(TimeUnit.SECONDS, unit) ? every(time) : other(TimeUnit.SECONDS, unit))           // 秒
                .instance();

        String expression = quartzBuiltCronExpression.asString();
        cronExpressionGeneratePrint(quartzBuiltCronExpression, expression);
        return expression;
    }

    private static FieldExpression other(TimeUnit cur, TimeUnit unit) {
        return cur.compareTo(unit) > 0 ? always() : on(0);
    }

    private static void cronExpressionGeneratePrint(Cron quartzBuiltCronExpression, String expression) {
        try {
            String describe = CronDescriptor.instance().describe(quartzBuiltCronExpression);
            ZonedDateTime now = ZonedDateTime.now();
            ExecutionTime executionTime = ExecutionTime.forCron(quartzBuiltCronExpression);
            log.info("表达式描述：{} -> {}", describe, expression);
            log.info("下次执行时间是：{}", executionTime.nextExecution(now).orElseThrow().format(df));
        } catch (NoSuchElementException e) {
            throw new IllegalArgumentException("调度时间已过期");
        }
    }

    public static Long computePeriod(String expression, LocalDateTime now) {
        CronParser cronParser = new CronParser(cronDefinition);
        try {
            Cron cron = cronParser.parse(expression);
            ExecutionTime executionTime = ExecutionTime.forCron(cron);
            Optional<ZonedDateTime> nextExecution = executionTime.nextExecution(now.atZone(ZoneId.systemDefault()));
            Optional<ZonedDateTime> followingExecution = nextExecution.isPresent() ? executionTime.nextExecution(nextExecution.get()) : Optional.empty();
            if (nextExecution.isPresent() && followingExecution.isPresent()) {
                Duration duration = Duration.between(nextExecution.get(), followingExecution.get());
                return duration.toSeconds();
            }
        } catch (RuntimeException e) {
            log.error("cron 表达式无效：{}", expression);
        }
        return -1L;
    }
}
