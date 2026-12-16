package fi.oph.kitu.util.scheduling

import com.github.kagkarlsson.scheduler.serializer.Serializer
import no.bekk.dbscheduler.ui.log.LogRepository
import no.bekk.dbscheduler.ui.log.jdbc.IdProvider
import no.bekk.dbscheduler.ui.log.jdbc.JdbcLogRepository
import no.bekk.dbscheduler.ui.service.LogLogic
import no.bekk.dbscheduler.ui.util.Caching
import no.bekk.dbscheduler.uistarter.config.DbSchedulerUiProperties
import no.bekk.dbscheduler.uistarter.log.DbSchedulerUiLogProperties
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import javax.sql.DataSource

@Configuration
class DbSchedulerConfig {
    @Bean
    @ConditionalOnProperty(prefix = "db-scheduler-ui", name = ["history"], havingValue = "true")
    fun logLogic(
        dataSource: DataSource,
        caching: Caching,
        properties: DbSchedulerUiProperties,
        @Value($$"${db-scheduler-ui.log.table-name:scheduled_execution_logs}") logTableName: String,
        @Value($$"${db-scheduler-ui.log-limit:0}") logLimit: Int,
    ): LogLogic =
        LogLogic(
            dataSource,
            Serializer.DEFAULT_JAVA_SERIALIZER,
            caching,
            properties.taskData(),
            logTableName,
            logLimit,
        )

    @Bean
    @ConditionalOnProperty("db-scheduler-ui.log.enabled", havingValue = "true")
    fun logRepository(
        dataSource: DataSource,
        idProvider: IdProvider,
        properties: DbSchedulerUiLogProperties,
    ): LogRepository =
        JdbcLogRepository(
            dataSource,
            { Serializer.DEFAULT_JAVA_SERIALIZER },
            properties.tableName(),
            idProvider,
        )
}
