import { BaseError } from '../../errors';
import { logger } from '../logger';
import { KafkaMessage, MessageType, Message, Response } from './types';

export const createMessage = ({
  sourceId,
  messageId,
  transactionId,
  topic,
  uri,
  data,
  messageType = MessageType.MESSAGE,
  responseDestination
}: Message & { topic: string }): KafkaMessage => {
  return {
    topic,
    message: {
      messageType,
      sourceId,
      messageId: messageId || '',
      transactionId,
      uri,
      ...(responseDestination && { responseDestination }),
      data
    }
  };
};

export const getResponse = <T>(msg: Message): T => {
  if (msg.data != null) {
    const response: Response = msg.data;
    if (response.status != null) {
      throw new BaseError(
        response.status.code,
        response.status.message,
        response.status.data
      );
    } else {
      return response.data as T;
    }
  } else {
    logger.error(msg, 'no data in response of message');
    throw new BaseError();
  }
};
