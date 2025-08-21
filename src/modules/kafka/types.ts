import { BaseOptions, ConsumeOptions } from '@platformatic/kafka';

export interface KafkaConfig extends Omit<BaseOptions, 'clientId'> {
  clusterId: string;
  clientId?: string;
}

export interface KafkaConsumerConfig
  extends Omit<ConsumeOptions<string, string, string, string>, 'topics'> {
  topics?: string[];
  workers?: number;
}

export enum MessageType {
  MESSAGE = 'MESSAGE',
  REQUEST = 'REQUEST',
  RESPONSE = 'RESPONSE'
}

interface ResponseDestination {
  topic: string;
  uri: string;
}

export interface Message {
  messageType: MessageType;
  sourceId?: string;
  messageId?: string;
  transactionId: string;
  uri?: string;
  responseDestination?: ResponseDestination;
  data: Response;
}

export interface KafkaMessage {
  topic: string;
  message: Message;
  timeout?: number;
}

export interface Status {
  code: string;
  message: string;
  data: Record<string, unknown>;
}

export interface Response {
  status?: Status;
  data?: unknown;
}
