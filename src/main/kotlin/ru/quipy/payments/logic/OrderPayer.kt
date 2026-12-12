package ru.quipy.payments.logic

import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.apigateway.APIController.OrderStatus
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.orders.repository.OrderRepository
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.*
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.ceil
import kotlin.math.floor
import kotlin.math.min

@Service
class OrderPayer(
    paymentAccountProperties: List<PaymentAccountProperties>,
    @Value("\${payment.max-queue-wait-seconds:6.0}")
    maxQueueWaitSeconds: Double,
) {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
        private const val ADMISSION_WAIT_MILLIS = 250L
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    @Autowired
    private lateinit var paymentMetrics: PaymentMetrics

    @Autowired
    private lateinit var orderRepository: OrderRepository

    init {
        require(maxQueueWaitSeconds.isFinite() && maxQueueWaitSeconds > 0) {
            "Payment queue wait budget must be a positive number of seconds"
        }
        require(paymentAccountProperties.isNotEmpty()) { "No payment accounts configured" }
        paymentAccountProperties.forEach {
            require(it.rateLimitPerSec > 0 && it.parallelRequests > 0 && it.averageProcessingTime.toMillis() > 0) {
                "Invalid processing limits for payment account ${it.accountName}"
            }
        }
    }

    private val averageProcessingSeconds = paymentAccountProperties.sumOf {
        it.averageProcessingTime.toMillis() / 1000.0
    }
    private val effectiveRps = paymentAccountProperties.minOf {
        val accountProcessingSeconds = it.averageProcessingTime.toMillis() / 1000.0
        min(it.rateLimitPerSec.toDouble(), it.parallelRequests / accountProcessingSeconds)
    }
    private val workerCount = ceil(effectiveRps * averageProcessingSeconds).toInt().coerceAtLeast(1)
    private val queueCapacity = floor(effectiveRps * maxQueueWaitSeconds).toInt().coerceAtLeast(1)

    private val incomingRateLimiter = SlidingWindowRateLimiter(
        rate = paymentAccountProperties.minOf { it.rateLimitPerSec }.toLong(),
        window = Duration.ofSeconds(1),
    )

    private val dispatcher = Executors.newFixedThreadPool(
        64, NamedThreadFactory("payment-worker")
    ).asCoroutineDispatcher()
    private val scope = CoroutineScope(SupervisorJob() + dispatcher)
    private val queuedTasks = AtomicInteger()
    private val paymentQueue = Channel<suspend () -> Unit>(
        queueCapacity,
        onUndeliveredElement = { queuedTasks.decrementAndGet() },
    )

    @PostConstruct
    fun registerMetrics() {
        paymentMetrics.monitorQueue(queuedTasks)
        repeat(workerCount) {
            scope.launch {
                for (task in paymentQueue) {
                    queuedTasks.decrementAndGet()
                    try {
                        task()
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        logger.error("Payment task failed", e)
                    }
                }
            }
        }
    }

    @PreDestroy
    fun shutdown() {
        paymentQueue.cancel()
        scope.cancel()
        dispatcher.close()
    }

    suspend fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        paymentMetrics.recordIncoming()
        val createdAt = System.currentTimeMillis()
        val admissionDeadline = minOf(deadline, createdAt + ADMISSION_WAIT_MILLIS)
        if (!incomingRateLimiter.tick() && !incomingRateLimiter.tickSuspend(admissionDeadline)) {
            throw RejectedExecutionException("Payment admission rate limit exceeded")
        }
        val task: suspend () -> Unit = {
            val order = orderRepository.findById(orderId)
                ?: throw IllegalArgumentException("No such order $orderId")
            orderRepository.save(order.copy(status = OrderStatus.PAYMENT_IN_PROGRESS))

            val createdEvent = paymentESService.create {
                it.create(
                    paymentId,
                    orderId,
                    amount
                )
            }
            logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")

            paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
        }
        queuedTasks.incrementAndGet()
        if (paymentQueue.trySend(task).isFailure) {
            queuedTasks.decrementAndGet()
            throw RejectedExecutionException("Payment queue is full or closed")
        }
        return createdAt
    }
}
