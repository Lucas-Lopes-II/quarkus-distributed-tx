package fr.simplex_software.quarkus_xa.money_xfr.transfer_kafka.repository;

import fr.simplex_software.quarkus_xa.money_xfr.transfer_kafka.domain.*;
import io.quarkus.hibernate.orm.panache.*;
import jakarta.enterprise.context.*;

import java.time.*;
import java.util.*;

@ApplicationScoped
public class ProcessedRequestRepository implements PanacheRepositoryBase<ProcessedRequest, String>
{
  public Optional<ProcessedRequest> getProcessedRequest(String requestId)
  {
    return findByIdOptional(requestId);
  }

  public void record(ProcessedRequest processedRequest)
  {
    persist(processedRequest);
  }

  public void markPublished(String requestId, LocalDateTime publishedAt)
  {
    update("publishedAt = ?1 where requestId = ?2 and publishedAt is null", publishedAt, requestId);
  }
}
