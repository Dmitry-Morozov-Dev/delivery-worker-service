package com.messenger.delivery_worker_service.model.events;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record OnlineEvent(
        @JsonProperty("is_online") boolean isOnline,
        @JsonProperty("last_seen") Long lastSeen
) {}