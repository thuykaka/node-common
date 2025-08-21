import { randomUUID } from 'node:crypto';
import {
  Consumer,
  Message as StreamMessage,
  Producer,
  stringDeserializers,
  stringSerializers
} from '@platformatic/kafka';
import { forEach } from 'hwp';
import { BaseError, UriNotFoundError } from '../../errors';
import { logger } from '../logger';
import { createMessage } from './shares';
import {
  KafkaConfig,
  KafkaConsumerConfig,
  Message,
  MessageType,
  Response
} from './types';

export class ConsumerHandler {
  private consumer: Consumer<string, string, string, string>;
  private producer: Producer<string, string, string, string>;
  private workers: number;
  private routes: Record<string, (msg: Message) => boolean | Promise<unknown>> =
    {};

  private topics: string[] = [];

  constructor(
    public kafkaConfig: KafkaConfig,
    public consumerConfig?: KafkaConsumerConfig
  ) {
    this.consumer = new Consumer({
      groupId: kafkaConfig.clusterId,
      clientId:
        kafkaConfig.clientId ??
        `consumer-${kafkaConfig.clusterId}-${randomUUID()}`,
      bootstrapBrokers: kafkaConfig.bootstrapBrokers,
      deserializers: stringDeserializers,
      autocreateTopics: true
    });

    this.workers = consumerConfig?.workers || 16;

    this.producer = new Producer({
      clientId:
        kafkaConfig.clientId ??
        `producer-${kafkaConfig.clusterId}-${randomUUID()}`,
      bootstrapBrokers: kafkaConfig.bootstrapBrokers,
      serializers: stringSerializers,
      acks: 0,
      autocreateTopics: true
    });

    this.topics = consumerConfig?.topics ?? [this.kafkaConfig.clusterId];
  }

  async initialize(): Promise<void> {
    try {
      const startTime = Date.now();
      const stream = await this.consumer.consume({
        topics: this.topics,
        sessionTimeout: 10000,
        heartbeatInterval: 500,
        ...(this.consumerConfig ?? {})
      });

      const duration = Date.now() - startTime;
      logger.info(
        `kafka consumer handler for topics ${JSON.stringify(
          this.topics
        )} started with workers ${this.workers} took ${duration}ms`
      );

      forEach(
        stream,
        // eslint-disable-next-line @typescript-eslint/require-await
        async (message) => {
          void this.messageHandler(message);
        },
        this.workers
      ).catch((error) => {
        logger.error(error, 'Error while processing messages. Aborting ...');
      });
    } catch (error) {
      logger.error(error, 'Error while initializing Kafka consumer');
    }
  }

  register(uri: string, func: (msg: Message) => boolean | Promise<unknown>) {
    logger.info(`register handler for uri ${uri}`);
    this.routes[uri] = func;
  }

  isAlive(): boolean {
    return this.consumer.isActive();
  }

  async close(): Promise<void> {
    await this.consumer?.close();
  }

  private shouldReponse(message: Message): boolean {
    return !!message.responseDestination && !!message.responseDestination.topic;
  }

  private sendResponse(
    messageId: string,
    transactionId: string,
    topic: string,
    uri: string,
    data: Response
  ) {
    const message = createMessage({
      sourceId: this.kafkaConfig.clusterId,
      messageId,
      transactionId,
      topic,
      uri,
      data,
      messageType: MessageType.RESPONSE
    });

    const msgContent = JSON.stringify(message.message);

    logger.info(`send message ${msgContent} to topic ${message.topic}`);

    this.producer.send(
      {
        messages: [
          {
            topic: message.topic,
            value: msgContent
          }
        ]
      },
      (error, _) => {
        if (error) {
          logger.error(error, `send response to topic ${message.topic} failed`);
          return;
        }

        logger.info(`send response to topic ${message.topic} success`);
      }
    );
  }

  async messageHandler(
    message: StreamMessage<string, string, string, string>
  ): Promise<void> {
    if (message.value == null) {
      logger.warn('ignoring message with no value');
      return;
    }

    try {
      const startTime = Date.now();
      logger.info(
        `received message ${message.value}, latency: ${Date.now() - startTime}ms`
      );

      const parsedMessage = JSON.parse(message.value) as Message;

      const shouldRespone = this.shouldReponse(parsedMessage);

      const func = this.routes[parsedMessage.uri];

      if (!func) {
        if (shouldRespone) {
          const duration = Date.now() - startTime;
          logger.info(
            `1. handling request ${parsedMessage.uri} - ${parsedMessage.transactionId} took ${duration}ms`
          );
          this.sendResponse(
            parsedMessage.messageId,
            parsedMessage.transactionId,
            parsedMessage.responseDestination.topic,
            parsedMessage.responseDestination.uri,
            new UriNotFoundError(parsedMessage.uri).toResponse()
          );
        }
      } else {
        const excute = func(parsedMessage);

        if (excute === true) {
          const duration = Date.now() - startTime;
          logger.info(
            `2. forward request ${parsedMessage.uri} - ${parsedMessage.transactionId} took ${duration}ms`
          );
          return;
        }

        if (excute instanceof Promise) {
          try {
            const excuteResult = await excute;
            if (shouldRespone) {
              this.sendResponse(
                parsedMessage.messageId,
                parsedMessage.transactionId,
                parsedMessage.responseDestination.topic,
                parsedMessage.responseDestination.uri,
                {
                  data: excuteResult
                }
              );
            }

            const duration = Date.now() - startTime;
            logger.info(
              `4. handle request ${parsedMessage.uri} - ${parsedMessage.transactionId} took ${duration}ms`
            );
          } catch (excuteError) {
            logger.error(
              excuteError,
              `Error while handling request ${parsedMessage.uri} - ${parsedMessage.transactionId}`
            );

            if (shouldRespone) {
              this.sendResponse(
                parsedMessage.messageId,
                parsedMessage.transactionId,
                parsedMessage.responseDestination.topic,
                parsedMessage.responseDestination.uri,
                BaseError.toResponseFromError(excuteError as BaseError)
              );
            }
            const duration = Date.now() - startTime;
            logger.info(
              `3. handle request ${parsedMessage.uri} - ${parsedMessage.transactionId} took ${duration}ms`
            );
          }
        }
      }
    } catch (error) {
      logger.error(
        error,
        `Error while handling request: ${JSON.stringify(message.value)}`
      );
    }
  }
}
