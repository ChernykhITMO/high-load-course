package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeoutOrNull
import org.springframework.http.client.reactive.ReactorClientHttpConnector
import org.springframework.web.reactive.function.client.WebClient
import org.springframework.web.util.UriComponentsBuilder
import reactor.netty.http.HttpProtocol
import reactor.netty.http.client.HttpClient
import reactor.netty.resources.ConnectionProvider
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.IOException
import java.net.SocketTimeoutException
import java.time.Duration
import java.util.*


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val paymentMetrics: PaymentMetrics,
    paymentConnections: ConnectionProvider,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
        private const val RESPONSE_GRACE_MILLIS = 200L
        private const val ACC_9_OUTGOING_RATE_LIMIT_PER_SEC = 110
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val paymentTimeReserveMillis = requestAverageProcessingTime.toMillis()
    private val providerAttemptTimeoutMillis = paymentTimeReserveMillis.takeIf { accountName == "acc-7" }
    private val rateLimitPerSec = if (accountName == "acc-9") {
        minOf(properties.rateLimitPerSec, ACC_9_OUTGOING_RATE_LIMIT_PER_SEC)
    } else {
        properties.rateLimitPerSec
    }
    private val parallelRequests = properties.parallelRequests

    private val client = WebClient.builder()
        .clientConnector(ReactorClientHttpConnector(
            HttpClient.create(paymentConnections)
                .protocol(HttpProtocol.H2C, HttpProtocol.HTTP11)
                .disableRetry(providerAttemptTimeoutMillis != null)
        ))
        .build()
    private val rateLimiter = SlidingWindowRateLimiter(
        rate = rateLimitPerSec.toLong(),
        window = Duration.ofSeconds(1)
    )
    private val semaphore = Semaphore(parallelRequests)

    override suspend fun performPaymentAsync(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
    ) {
        if (rejectIfTooLate(paymentId, paymentStartedAt, deadline)) {
            return
        }

        val waitUntilMillis = deadline - paymentTimeReserveMillis

        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        val transactionId = UUID.randomUUID()

        try {
            val requestUri = UriComponentsBuilder
                .fromUriString("http://$paymentProviderHostPort/external/process")
                .queryParam("serviceName", serviceName)
                .queryParam("token", token)
                .queryParam("accountName", accountName)
                .queryParam("transactionId", transactionId)
                .queryParam("paymentId", paymentId)
                .queryParam("amount", amount)
                .build().encode().toUri()

            var retryAfter: PaymentCallOutcome? = null
            repeat(3) { attempt ->
                if (attempt > 0) {
                    delay(50L * attempt)
                }

                val submittedTransactionId = transactionId.takeIf { attempt > 0 && providerAttemptTimeoutMillis != null }
                if (rejectIfTooLate(paymentId, paymentStartedAt, deadline, submittedTransactionId)) {
                    return
                }

                val semaphoreWaitMillis = (waitUntilMillis - now()).coerceAtLeast(0L)
                var acquired = false
                try {
                    if (withTimeoutOrNull(semaphoreWaitMillis) {
                            semaphore.acquire()
                            acquired = true
                        } == null) {
                        rejectIfTooLate(paymentId, paymentStartedAt, deadline, submittedTransactionId)
                        return
                    }
                    if (!rateLimiter.tickSuspend(waitUntilMillis)) {
                        rejectIfTooLate(paymentId, paymentStartedAt, deadline, submittedTransactionId)
                        return
                    }

                    if (rejectIfTooLate(paymentId, paymentStartedAt, deadline, submittedTransactionId)) {
                        return
                    }

                    if (attempt == 0) {
                        paymentESService.update(paymentId) {
                            it.logSubmission(
                                success = true,
                                transactionId,
                                now(),
                                Duration.ofMillis(now() - paymentStartedAt),
                            )
                        }

                        logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")
                    }

                    val remainingMillis = (deadline - now()).coerceAtLeast(1L)
                    val providerTimeoutMillis = providerAttemptTimeoutMillis?.let {
                        minOf(it, (remainingMillis - RESPONSE_GRACE_MILLIS).coerceAtLeast(1L))
                    }
                    val requestWithTimeout = providerTimeoutMillis?.let {
                        UriComponentsBuilder.fromUri(requestUri)
                            .queryParam("timeout", Duration.ofMillis(it).toString())
                            .build(true).toUri()
                    } ?: requestUri
                    val clientTimeoutMillis = providerTimeoutMillis?.let {
                        minOf(remainingMillis, it + RESPONSE_GRACE_MILLIS)
                    } ?: remainingMillis

                    paymentMetrics.recordOutgoing(accountName, retryAfter)
                    val startedAt = System.nanoTime()
                    val (status, body) = try {
                        val response = withTimeoutOrNull(clientTimeoutMillis) {
                            client.post().uri(requestWithTimeout)
                                .exchangeToMono { it.toEntity(String::class.java) }
                                .awaitSingle()
                        } ?: throw SocketTimeoutException("Payment call deadline exceeded")
                        run {
                            val responseBody = response.body
                            val body = try {
                                mapper.readValue(responseBody, ExternalSysResponse::class.java)
                                    ?: throw IOException("Null payment provider response")
                            } catch (e: Exception) {
                                logger.error(
                                    "[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: ${response.statusCode.value()}, reason: ${e.message}",
                                    e,
                                )
                                ExternalSysResponse(
                                    transactionId.toString(),
                                    paymentId.toString(),
                                    false,
                                    e.message,
                                )
                            }
                            response.statusCode.value() to body
                        }
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        val timedOut = e is SocketTimeoutException
                        paymentMetrics.recordCallDuration(
                            accountName,
                            if (timedOut) PaymentCallOutcome.CLIENT_TIMEOUT else PaymentCallOutcome.FAILED,
                            Duration.ofNanos(System.nanoTime() - startedAt),
                        )
                        throw e
                    }

                    val outcome = when {
                        body.result -> PaymentCallOutcome.SUCCESS
                        providerTimeoutMillis != null && status == 408 && body.message == "Timeout" ->
                            PaymentCallOutcome.PROVIDER_TIMEOUT
                        body.message == "Temporary error" -> PaymentCallOutcome.TEMPORARY_ERROR
                        else -> PaymentCallOutcome.FAILED
                    }
                    paymentMetrics.recordCallDuration(accountName, outcome, Duration.ofNanos(System.nanoTime() - startedAt))

                    logger.warn(
                        "[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}"
                    )

                    if (outcome.retryable && attempt < 2) {
                        retryAfter = outcome
                        return@repeat
                    }

                    paymentESService.update(paymentId) {
                        it.logProcessing(
                            body.result,
                            now(),
                            transactionId,
                            reason = body.message,
                        )
                    }

                    paymentMetrics.recordCompleted(
                        accountName,
                        success = body.result,
                    )
                    return
                } finally {
                    if (acquired) semaphore.release()
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            when (e) {
                is SocketTimeoutException -> {
                    logger.error(
                        "[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId",
                        e,
                    )

                    paymentESService.update(paymentId) {
                        it.logProcessing(
                            false,
                            now(),
                            transactionId,
                            reason = "Request timeout.",
                        )
                    }

                    paymentMetrics.recordCompleted(
                        accountName,
                        success = false,
                    )
                }

                else -> {
                    logger.error(
                        "[$accountName] Payment failed for txId: $transactionId, payment: $paymentId",
                        e,
                    )

                    paymentESService.update(paymentId) {
                        it.logProcessing(
                            false,
                            now(),
                            transactionId,
                            reason = e.message,
                        )
                    }

                    paymentMetrics.recordCompleted(
                        accountName,
                        success = false,
                    )
                }
            }
        }
    }

    private fun rejectIfTooLate(
        paymentId: UUID,
        paymentStartedAt: Long,
        deadline: Long,
        submittedTransactionId: UUID? = null,
    ): Boolean {
        val checkedAt = now()
        val remainingMillis = deadline - checkedAt

        if (remainingMillis > paymentTimeReserveMillis) {
            return false
        }

        val transactionId = submittedTransactionId ?: UUID.randomUUID()

        if (submittedTransactionId == null) {
            paymentESService.update(paymentId) {
                it.logSubmission(
                    success = false,
                    transactionId = transactionId,
                    startedAt = checkedAt,
                    spentInQueueDuration = Duration.ofMillis(
                        checkedAt - paymentStartedAt
                    ),
                )
            }
        }

        paymentESService.update(paymentId) {
            it.logProcessing(
                success = false,
                processedAt = now(),
                transactionId = transactionId,
                reason = "Not enough time before payment deadline",
            )
        }

        paymentMetrics.recordCompleted(accountName, success = false)

        return true
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
