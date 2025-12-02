package com.messenger.delivery_worker_service.model.events;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.messenger.delivery_worker_service.model.dto.MediaDTO;
import com.messenger.delivery_worker_service.model.enums.EventType;
import com.messenger.delivery_worker_service.model.enums.MessageStatus;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
@Value
@Builder
@Jacksonized
public class MessageEnvelope {
    EventType type;
    String tempId;
    String realId;
    String chatId;
    String senderId;
    String senderName;
    String senderAvatar;
    String receiverId;
    String content;
    List<MediaDTO> mediaDTOS;
    String replyTo;
    Boolean isEdited;
    MessageStatus status;
    Long timestamp;
    Boolean typing;
    OnlineEvent online;
    EditEvent edit;
    DeleteEvent delete;
    String readUpTo;
}