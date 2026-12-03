package fr.simplex_software.quarkus_xa.money_xfr.transfer_kafka.domain;

import jakarta.persistence.*;

import java.time.*;

@Entity
@Table(name = "PROCESSED_REQUESTS")
public class ProcessedRequest
{
  @Id
  @Column(name = "REQUEST_ID", length = 64, nullable = false, updatable = false)
  private String requestId;
  @Column(name = "TRANSFER_ID", length = 20, nullable = false)
  private String transferId;
  @Column(name = "PROCESSED_AT", nullable = false)
  private LocalDateTime processedAt;
  @Column(name = "OUTCOME", columnDefinition = "TEXT")
  private String outcome;
  @Column(name = "PUBLISHED_AT")
  private LocalDateTime publishedAt;

  public ProcessedRequest()
  {
  }

  public ProcessedRequest(String requestId, String transferId, LocalDateTime processedAt)
  {
    this(requestId, transferId, processedAt, null);
  }

  public ProcessedRequest(String requestId, String transferId, LocalDateTime processedAt, String outcome)
  {
    this.requestId = requestId;
    this.transferId = transferId;
    this.processedAt = processedAt;
    this.outcome = outcome;
  }

  public String getRequestId()
  {
    return requestId;
  }

  public void setRequestId(String requestId)
  {
    this.requestId = requestId;
  }

  public String getTransferId()
  {
    return transferId;
  }

  public void setTransferId(String transferId)
  {
    this.transferId = transferId;
  }

  public LocalDateTime getProcessedAt()
  {
    return processedAt;
  }

  public void setProcessedAt(LocalDateTime processedAt)
  {
    this.processedAt = processedAt;
  }

  public String getOutcome()
  {
    return outcome;
  }

  public void setOutcome(String outcome)
  {
    this.outcome = outcome;
  }

  public LocalDateTime getPublishedAt()
  {
    return publishedAt;
  }

  public void setPublishedAt(LocalDateTime publishedAt)
  {
    this.publishedAt = publishedAt;
  }

  public boolean isPublished()
  {
    return publishedAt != null;
  }
}
