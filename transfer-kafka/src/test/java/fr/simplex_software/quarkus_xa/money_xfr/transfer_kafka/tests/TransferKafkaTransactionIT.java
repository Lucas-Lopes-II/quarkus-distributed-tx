package fr.simplex_software.quarkus_xa.money_xfr.transfer_kafka.tests;

import fr.simplex_software.quarkus_xa.money_xfr.account_repository.*;
import fr.simplex_software.quarkus_xa.money_xfr.common.domain.*;
import fr.simplex_software.quarkus_xa.money_xfr.transfer_core.domain.*;
import fr.simplex_software.quarkus_xa.money_xfr.transfer_core.repository.*;
import fr.simplex_software.quarkus_xa.money_xfr.transfer_kafka.domain.*;
import fr.simplex_software.quarkus_xa.money_xfr.transfer_kafka.messaging.*;
import fr.simplex_software.quarkus_xa.money_xfr.transfer_kafka.repository.*;
import io.quarkus.narayana.jta.*;
import io.quarkus.test.junit.*;
import io.restassured.http.*;
import io.smallrye.reactive.messaging.kafka.api.*;
import jakarta.inject.*;
import org.eclipse.microprofile.reactive.messaging.*;
import org.junit.jupiter.api.*;

import java.math.*;
import java.time.*;
import java.util.*;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.containsString;

@QuarkusTest
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TransferKafkaTransactionIT
{
  private static final String SOURCE = "ACC123";
  private static final String DESTINATION = "ACC321";
  private static final BigDecimal AMOUNT = new BigDecimal("12.34");
  private static final Duration TIMEOUT = Duration.ofSeconds(30);
  private static final Duration QUIET_PERIOD = Duration.ofSeconds(2);

  @Inject
  AccountRepository accountRepository;
  @Inject
  ProcessedRequestRepository processedRequestRepository;
  @Inject
  TransferRepository transferRepository;
  @Inject
  TransferEventObserver observer;
  @Inject
  TransferRequestListener listener;
  @Inject
  FailureInjection failureInjection;
  @Inject
  @Channel("transfer-requests-out")
  Emitter<TransferRequest> requests;

  private BigDecimal balanceOf(String accountId)
  {
    return QuarkusTransaction.requiringNew()
      .call(() -> accountRepository.getAccount(accountId).orElseThrow().getBalance());
  }

  private ProcessedRequest processedRequestOf(String requestId)
  {
    return QuarkusTransaction.requiringNew()
      .call(() -> processedRequestRepository.getProcessedRequest(requestId).orElseThrow());
  }

  private void recordUnpublished(String requestId, String transferId)
  {
    QuarkusTransaction.requiringNew().run(() ->
    {
      transferRepository.createTransfer(new Transfer(transferId, SOURCE, DESTINATION, AMOUNT, "EUR",
        TransferStatus.COMPLETED, LocalDateTime.now()));
      processedRequestRepository.record(
        new ProcessedRequest(requestId, transferId, LocalDateTime.now()));
    });
  }

  private void publish(String requestId, BigDecimal amount)
  {
    requests.send(Message.of(new TransferRequest(SOURCE, DESTINATION, amount, "EUR"))
      .addMetadata(OutgoingKafkaRecordMetadata.<String>builder().withKey(requestId).build()));
  }

  private List<TransferEvent> eventsOf(String requestId)
  {
    return observer.received().stream().filter(event -> requestId.equals(event.requestId())).toList();
  }

  @Test
  @Order(10)
  public void listener_validRequest_movesTheMoneyAndPublishesOneEvent()
  {
    String requestId = "REQ-COMMIT";
    BigDecimal sourceBefore = balanceOf(SOURCE);
    BigDecimal destinationBefore = balanceOf(DESTINATION);

    publish(requestId, AMOUNT);

    await().atMost(TIMEOUT).untilAsserted(() ->
    {
      assertThat(listener.deliveriesOf(requestId)).isEqualTo(1);
      assertThat(balanceOf(SOURCE)).isEqualByComparingTo(sourceBefore.subtract(AMOUNT));
      assertThat(balanceOf(DESTINATION)).isEqualByComparingTo(destinationBefore.add(AMOUNT));
      assertThat(eventsOf(requestId)).singleElement()
        .extracting(TransferEvent::status).isEqualTo(TransferStatus.COMPLETED);
    });
  }

  @Test
  @Order(20)
  public void listener_failureBetweenTheCommits_rewindsBothResourcesAndTheBrokerRedelivers()
  {
    String requestId = "REQ-ROLLBACK";
    BigDecimal sourceBefore = balanceOf(SOURCE);
    BigDecimal destinationBefore = balanceOf(DESTINATION);
    failureInjection.armOnce(requestId);

    publish(requestId, AMOUNT);

    await().atMost(TIMEOUT)
      .untilAsserted(() -> assertThat(listener.deliveriesOf(requestId)).isEqualTo(2));
    await().atMost(TIMEOUT).untilAsserted(() ->
    {
      assertThat(balanceOf(SOURCE)).isEqualByComparingTo(sourceBefore.subtract(AMOUNT));
      assertThat(balanceOf(DESTINATION)).isEqualByComparingTo(destinationBefore.add(AMOUNT));
      assertThat(eventsOf(requestId)).singleElement()
        .extracting(TransferEvent::status).isEqualTo(TransferStatus.COMPLETED);
    });
  }

  @Test
  @Order(25)
  public void listener_failureAfterTheDatabaseCommit_publishesTheOutcomeOnRedelivery()
  {
    String requestId = "REQ-LOST-OUTCOME";
    BigDecimal sourceBefore = balanceOf(SOURCE);
    BigDecimal destinationBefore = balanceOf(DESTINATION);
    failureInjection.armAbortOnce(requestId);

    publish(requestId, AMOUNT);

    await().atMost(TIMEOUT)
      .untilAsserted(() -> assertThat(listener.deliveriesOf(requestId)).isEqualTo(2));
    await().atMost(TIMEOUT).untilAsserted(() ->
    {
      assertThat(balanceOf(SOURCE)).isEqualByComparingTo(sourceBefore.subtract(AMOUNT));
      assertThat(balanceOf(DESTINATION)).isEqualByComparingTo(destinationBefore.add(AMOUNT));
      assertThat(eventsOf(requestId)).singleElement()
        .extracting(TransferEvent::status, TransferEvent::transferId)
        .containsExactly(TransferStatus.COMPLETED, processedRequestOf(requestId).getTransferId());
      assertThat(processedRequestOf(requestId).isPublished()).isTrue();
    });
    assertThat(listener.deliveriesOf(requestId)).isEqualTo(2);
  }

  @Test
  @Order(30)
  public void listener_insufficientFunds_commitsARejectionAndLeavesTheBalances()
  {
    String requestId = "REQ-REJECTED";
    BigDecimal sourceBefore = balanceOf(SOURCE);
    BigDecimal destinationBefore = balanceOf(DESTINATION);

    publish(requestId, sourceBefore.add(new BigDecimal("1000000.00")));

    await().atMost(TIMEOUT).untilAsserted(() ->
    {
      assertThat(eventsOf(requestId)).singleElement()
        .extracting(TransferEvent::status).isEqualTo(TransferStatus.REJECTED);
      assertThat(eventsOf(requestId).getFirst().reason()).contains("###");
      assertThat(balanceOf(SOURCE)).isEqualByComparingTo(sourceBefore);
      assertThat(balanceOf(DESTINATION)).isEqualByComparingTo(destinationBefore);
    });
    assertThat(listener.deliveriesOf(requestId)).isEqualTo(1);
  }

  @Test
  @Order(35)
  public void listener_failureAfterARejectionIsCommitted_publishesTheStoredReasonOnRedelivery()
  {
    String requestId = "REQ-LOST-REJECTION";
    BigDecimal sourceBefore = balanceOf(SOURCE);
    BigDecimal destinationBefore = balanceOf(DESTINATION);
    failureInjection.armAbortOnce(requestId);

    publish(requestId, sourceBefore.add(new BigDecimal("1000000.00")));

    await().atMost(TIMEOUT)
      .untilAsserted(() -> assertThat(listener.deliveriesOf(requestId)).isEqualTo(2));
    await().atMost(TIMEOUT).untilAsserted(() ->
    {
      assertThat(eventsOf(requestId)).singleElement()
        .extracting(TransferEvent::status, TransferEvent::transferId)
        .containsExactly(TransferStatus.REJECTED, processedRequestOf(requestId).getTransferId());
      assertThat(eventsOf(requestId).getFirst().reason()).contains("###");
      assertThat(processedRequestOf(requestId).isPublished()).isTrue();
      assertThat(balanceOf(SOURCE)).isEqualByComparingTo(sourceBefore);
      assertThat(balanceOf(DESTINATION)).isEqualByComparingTo(destinationBefore);
    });
    assertThat(listener.deliveriesOf(requestId)).isEqualTo(2);
  }

  @Test
  @Order(40)
  public void listener_requestAlreadyApplied_movesTheMoneyOnlyOnce()
  {
    String requestId = "REQ-REPLAYED";
    BigDecimal sourceBefore = balanceOf(SOURCE);

    publish(requestId, AMOUNT);
    await().atMost(TIMEOUT).untilAsserted(() ->
      assertThat(balanceOf(SOURCE)).isEqualByComparingTo(sourceBefore.subtract(AMOUNT)));

    publish(requestId, AMOUNT);
    await().atMost(TIMEOUT)
      .untilAsserted(() -> assertThat(listener.deliveriesOf(requestId)).isEqualTo(2));
    assertThat(processedRequestOf(requestId).isPublished()).isTrue();
    assertThat(balanceOf(SOURCE)).isEqualByComparingTo(sourceBefore.subtract(AMOUNT));
    await().during(QUIET_PERIOD).atMost(TIMEOUT)
      .untilAsserted(() -> assertThat(eventsOf(requestId)).hasSize(1));
  }

  @Test
  @Order(45)
  public void listener_transferCorrectedBeforeTheReplay_publishesTheCorrectedTransfer()
  {
    String requestId = "REQ-CORRECTED";
    String transferId = "TRF-CORRECTED";
    BigDecimal corrected = new BigDecimal("43.21");
    BigDecimal sourceBefore = balanceOf(SOURCE);
    recordUnpublished(requestId, transferId);

    given().contentType(ContentType.JSON)
      .body(Map.of("sourceAccountId", SOURCE, "destinationAccountId", DESTINATION,
        "amount", corrected, "currency", "EUR", "status", TransferStatus.COMPLETED.name(),
        "timestamp", "2026-01-01T10:00:00"))
      .when().put("/xfers/{id}", transferId)
      .then().statusCode(200);
    publish(requestId, AMOUNT);

    await().atMost(TIMEOUT).untilAsserted(() ->
    {
      assertThat(eventsOf(requestId)).singleElement().satisfies(event ->
      {
        assertThat(event.transferId()).isEqualTo(transferId);
        assertThat(event.amount()).isEqualByComparingTo(corrected);
      });
      assertThat(processedRequestOf(requestId).isPublished()).isTrue();
    });
    assertThat(listener.deliveriesOf(requestId)).isEqualTo(1);
    assertThat(balanceOf(SOURCE)).isEqualByComparingTo(sourceBefore);
  }

  @Test
  @Order(47)
  public void listener_transferDeletedBeforeTheReplay_publishesNothing()
  {
    String requestId = "REQ-DELETED";
    String transferId = "TRF-DELETED";
    BigDecimal sourceBefore = balanceOf(SOURCE);
    recordUnpublished(requestId, transferId);

    given().when().delete("/xfers/{id}", transferId).then().statusCode(204);
    publish(requestId, AMOUNT);

    await().atMost(TIMEOUT)
      .untilAsserted(() -> assertThat(processedRequestOf(requestId).isPublished()).isTrue());
    assertThat(listener.deliveriesOf(requestId)).isEqualTo(1);
    assertThat(balanceOf(SOURCE)).isEqualByComparingTo(sourceBefore);
    await().during(QUIET_PERIOD).atMost(TIMEOUT)
      .untilAsserted(() -> assertThat(eventsOf(requestId)).isEmpty());
  }

  @Test
  @Order(50)
  public void accountEndpoint_existingAccount_reportsTheSameBalanceAsTheRepository()
  {
    BigDecimal reported = new BigDecimal(given().when().get("/kafka/accounts/{id}", SOURCE)
      .then().statusCode(200).extract().jsonPath().getString("balance"));

    assertThat(reported).isEqualByComparingTo(balanceOf(SOURCE));
  }

  @Test
  @Order(60)
  public void accountEndpoint_unknownAccount_returnsNotFoundCarryingTheReason()
  {
    given().when().get("/kafka/accounts/{id}", "ACC-ABSENT")
      .then().statusCode(404).body(containsString("###"));
  }

  @Test
  @Order(70)
  public void haltOnceEndpoint_armsAnIdentifierConsumedExactlyOnce()
  {
    String requestId = "REQ-HALT-ARMING";

    given().when().post("/kafka/halt-once/{id}", requestId).then().statusCode(204);

    assertThat(failureInjection.consumeHalt(requestId)).isTrue();
    assertThat(failureInjection.consumeHalt(requestId)).isFalse();
  }

  @Test
  @Order(80)
  public void haltArming_identifierNeverArmed_isNotConsumed()
  {
    assertThat(failureInjection.consumeHalt("REQ-NEVER-ARMED")).isFalse();
  }

  @Test
  @Order(90)
  public void publicationMark_writtenTwice_keepsTheFirstMoment()
  {
    String requestId = "REQ-MARKED-TWICE";
    LocalDateTime firstMoment = LocalDateTime.of(2026, 1, 1, 10, 0);
    QuarkusTransaction.requiringNew().run(() -> processedRequestRepository
      .record(new ProcessedRequest(requestId, "TRF-MARKED-TWICE", LocalDateTime.now())));

    QuarkusTransaction.requiringNew()
      .run(() -> processedRequestRepository.markPublished(requestId, firstMoment));
    QuarkusTransaction.requiringNew()
      .run(() -> processedRequestRepository.markPublished(requestId, firstMoment.plusHours(1)));

    assertThat(processedRequestOf(requestId).getPublishedAt()).isEqualTo(firstMoment);
  }
}
