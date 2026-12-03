package fr.simplex_software.quarkus_xa.money_xfr.transfer_kafka.messaging;

import com.fasterxml.jackson.core.*;
import com.fasterxml.jackson.databind.*;
import fr.simplex_software.quarkus_xa.money_xfr.common.*;
import fr.simplex_software.quarkus_xa.money_xfr.common.domain.*;
import fr.simplex_software.quarkus_xa.money_xfr.common.exception.*;
import fr.simplex_software.quarkus_xa.money_xfr.transfer_core.domain.*;
import fr.simplex_software.quarkus_xa.money_xfr.transfer_core.repository.*;
import fr.simplex_software.quarkus_xa.money_xfr.transfer_core.service.*;
import fr.simplex_software.quarkus_xa.money_xfr.transfer_kafka.domain.*;
import fr.simplex_software.quarkus_xa.money_xfr.transfer_kafka.repository.*;
import io.quarkus.narayana.jta.*;
import io.smallrye.common.annotation.*;
import io.smallrye.mutiny.*;
import io.smallrye.mutiny.infrastructure.*;
import io.smallrye.reactive.messaging.kafka.api.*;
import io.smallrye.reactive.messaging.kafka.transactions.*;
import jakarta.enterprise.context.*;
import jakarta.inject.*;
import org.eclipse.microprofile.reactive.messaging.*;
import org.jboss.logging.*;

import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

@ApplicationScoped
public class TransferRequestListener
{
  @Inject
  TransferService transferService;
  @Inject
  TransferRepository transferRepository;
  @Inject
  ProcessedRequestRepository processedRequestRepository;
  @Inject
  FailureInjection failureInjection;
  @Inject
  ObjectMapper objectMapper;
  @Inject
  Logger logger;
  @Channel("transfer-events")
  KafkaTransactions<TransferEvent> emitter;

  private final Map<String, AtomicInteger> deliveries = new ConcurrentHashMap<>();

  public Map<String, Integer> deliveries()
  {
    Map<String, Integer> snapshot = new HashMap<>();
    deliveries.forEach((requestId, count) -> snapshot.put(requestId, count.get()));
    return snapshot;
  }

  public int deliveriesOf(String requestId)
  {
    AtomicInteger count = deliveries.get(requestId);
    return count == null ? 0 : count.get();
  }

  @Incoming("transfer-requests")
  @Blocking
  public Uni<Void> onTransferRequest(Message<TransferRequest> message)
  {
    String requestId = requestIdOf(message);
    deliveries.computeIfAbsent(requestId, key -> new AtomicInteger()).incrementAndGet();
    return emitter.withTransaction(message, tx ->
    {
      try
      {
        apply(requestId, message.getPayload()).ifPresent(tx::send);
        if (failureInjection.consumeHalt(requestId))
          Runtime.getRuntime().halt(1);
        if (failureInjection.consumeAbort(requestId))
          throw new IllegalStateException(
            "### injected failure between the database commit and the Kafka commit");
        return Uni.createFrom().voidItem();
      }
      catch (RuntimeException runtimeException)
      {
        return Uni.createFrom().failure(runtimeException);
      }
    })
      .emitOn(Infrastructure.getDefaultWorkerPool())
      .invoke(() -> markPublished(requestId))
      .onItemOrFailure().transformToUni((item, failure) -> Uni.createFrom()
        .completionStage(failure == null ? message.ack() : message.nack(failure)));
  }

  private Optional<TransferEvent> apply(String requestId, TransferRequest request)
  {
    Optional<ProcessedRequest> processed = QuarkusTransaction.requiringNew()
      .call(() -> processedRequestRepository.getProcessedRequest(requestId));
    if (processed.isPresent())
      return unpublishedOutcomeOf(processed.get());
    try
    {
      return Optional.of(complete(requestId, request));
    }
    catch (ApplicationException rejection)
    {
      return Optional.of(reject(requestId, request, rejection.getMessage()));
    }
  }

  private Optional<TransferEvent> unpublishedOutcomeOf(ProcessedRequest processed)
  {
    if (processed.isPublished() || processed.getOutcome() == null)
      return Optional.empty();
    return Optional.of(fromJson(processed.getOutcome()));
  }

  private TransferEvent complete(String requestId, TransferRequest request)
  {
    return QuarkusTransaction.requiringNew().call(() ->
    {
      TransferDto transfer = transferService.processTransfer(request);
      TransferEvent event = TransferEvent.of(requestId, transfer);
      processedRequestRepository.record(new ProcessedRequest(requestId, transfer.getTransferId(),
        LocalDateTime.now(), toJson(event)));
      if (failureInjection.consume(requestId))
        throw new IllegalStateException(
          "### injected failure between the database write and the Kafka commit");
      return event;
    });
  }

  private TransferEvent reject(String requestId, TransferRequest request, String reason)
  {
    return QuarkusTransaction.requiringNew().call(() ->
    {
      Transfer rejected = new Transfer(Common.getRandomId(), request.getSourceAccountId(),
        request.getDestinationAccountId(), request.getAmount(), request.getCurrency(),
        TransferStatus.REJECTED, LocalDateTime.now());
      transferRepository.createTransfer(rejected);
      TransferEvent event = TransferEvent.of(requestId, rejected.toDto(), reason);
      processedRequestRepository.record(new ProcessedRequest(requestId, rejected.getTransferId(),
        LocalDateTime.now(), toJson(event)));
      return event;
    });
  }

  private void markPublished(String requestId)
  {
    try
    {
      QuarkusTransaction.requiringNew()
        .run(() -> processedRequestRepository.markPublished(requestId, LocalDateTime.now()));
    }
    catch (RuntimeException runtimeException)
    {
      logger.warnf(runtimeException, "### the outcome of %s is published but not marked as such, "
        + "so a replay of this request would publish it again", requestId);
    }
  }

  private String toJson(TransferEvent event)
  {
    try
    {
      return objectMapper.writeValueAsString(event);
    }
    catch (JsonProcessingException jsonProcessingException)
    {
      throw new IllegalStateException("### the outcome of %s cannot be stored"
        .formatted(event.requestId()), jsonProcessingException);
    }
  }

  private TransferEvent fromJson(String outcome)
  {
    try
    {
      return objectMapper.readValue(outcome, TransferEvent.class);
    }
    catch (JsonProcessingException jsonProcessingException)
    {
      throw new IllegalStateException("### the stored outcome %s cannot be read"
        .formatted(outcome), jsonProcessingException);
    }
  }

  private String requestIdOf(Message<TransferRequest> message)
  {
    return message.getMetadata(IncomingKafkaRecordMetadata.class)
      .map(metadata -> String.valueOf(metadata.getKey()))
      .orElseGet(Common::getRandomId);
  }
}
