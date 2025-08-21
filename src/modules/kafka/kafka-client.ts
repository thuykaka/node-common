import { randomUUID } from 'node:crypto';
import {
  Consumer,
  Producer,
  stringDeserializers,
  stringSerializers,
  Message as StreamMessage
} from '@platformatic/kafka';
import { forEach } from 'hwp';
import { BaseError, TimeoutError } from '../../errors';
import { sleep } from '../../utils';
import { logger } from '../logger';
import { createMessage } from './shares';
import {
  KafkaConfig,
  KafkaConsumerConfig,
  Message,
  MessageType
} from './types';

type PendingMessage = {
  resolve: (value: Message) => void;
  createdAt: number;
  timeout?: NodeJS.Timeout;
};

export class KafkaTransporter {
  private pendingMessages = new Map<string, PendingMessage>();

  private producer: Producer<string, string, string, string>;
  private consumer: Consumer<string, string, string, string>;
  private responseTopic: string;
  private workers: number;

  // State for check consumer health
  private consumerAlive = false;
  private maxRestartConsumerCount = 5;
  private isRestartingConsumer = false;
  private retryRestartConsumerCount = 0;
  private lastPongTime: number = Date.now();
  private pingTimer?: NodeJS.Timeout;
  private healthCheckTimer?: NodeJS.Timeout;

  constructor(
    public kafkaConfig: KafkaConfig,
    public consumerConfig?: KafkaConsumerConfig,
    intervalCheckConsumer?: number,
    public expiredTime?: number
  ) {
    this.producer = new Producer({
      clientId:
        kafkaConfig.clientId ??
        `producer-${kafkaConfig.clusterId}-${randomUUID()}`,
      bootstrapBrokers: kafkaConfig.bootstrapBrokers,
      serializers: stringSerializers,
      acks: 0,
      autocreateTopics: true
    });

    this.responseTopic = `${kafkaConfig.clusterId}.response.${randomUUID()}`;

    this.workers = consumerConfig?.workers || 16;
    this.expiredTime = expiredTime || 60000;

    if (intervalCheckConsumer) {
      this.startPing(intervalCheckConsumer);
      this.startHealthCheck(intervalCheckConsumer);
    }
  }

  async initialize() {
    this.consumer = new Consumer({
      groupId: `${this.kafkaConfig.clusterId}-${randomUUID()}`,
      clientId:
        this.kafkaConfig.clientId ??
        `consumer-${this.kafkaConfig.clusterId}-${randomUUID()}`,
      bootstrapBrokers: this.kafkaConfig.bootstrapBrokers,
      deserializers: stringDeserializers,
      autocreateTopics: true
    });

    try {
      const startTime = Date.now();

      const stream = await this.consumer.consume({
        topics: [this.responseTopic],
        sessionTimeout: 30000,
        autocommit: true,
        ...(this.consumerConfig ?? {})
      });

      const duration = Date.now() - startTime;
      logger.info(
        `init response listener [${this.responseTopic}] started with workers ${this.workers} took ${duration}ms`
      );

      forEach(
        stream,
        // eslint-disable-next-line @typescript-eslint/require-await
        async (message) => {
          void this.messageHandler(message);
        },
        this.workers
      ).catch((err) => {
        logger.error(err, 'Error while processing messages. Aborting ...');
      });

      this.consumerAlive = true;
    } catch (error) {
      logger.error(error, 'init response listener failed');
    }
  }

  async close() {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
    }

    if (this.healthCheckTimer) {
      clearInterval(this.healthCheckTimer);
    }

    await this.consumer?.close();
    await this.producer?.close();

    this.pendingMessages.clear();
  }

  private async restartConsumer(): Promise<void> {
    if (this.isRestartingConsumer) return;
    this.isRestartingConsumer = true;
    await this.consumer?.close();

    // exponential backoff (max 30s)
    const delay = Math.min(1000 * 2 ** this.retryRestartConsumerCount, 30000);
    logger.info(`waiting ${delay}ms before restart...`);
    await sleep(delay);

    try {
      if (this.retryRestartConsumerCount > this.maxRestartConsumerCount) {
        logger.error(
          `exceeded maximum restart attempts (${this.maxRestartConsumerCount}). exiting...`
        );
        await this.close();
        process.exit(1);
      }

      await this.initialize();
      this.lastPongTime = Date.now();
      this.retryRestartConsumerCount = 0;
      logger.info('consumer restarted successfully');
    } catch (error) {
      this.retryRestartConsumerCount++;
      logger.error(error, 'consumer restart failed');
    } finally {
      this.isRestartingConsumer = false;
    }
  }

  private startPing(interval: number) {
    this.pingTimer = setInterval(() => {
      if (this.consumerAlive) {
        this.ping();
      }
    }, interval);
  }

  private startHealthCheck(interval: number) {
    this.healthCheckTimer = setInterval(() => {
      const now = Date.now();
      if (now - this.lastPongTime > interval * 2 && !this.consumerAlive) {
        logger.error('consumer health check failed');
        this.restartConsumer().catch((error) => {
          logger.error(error, 'consumer restart failed');
        });
      }
    }, interval);
  }

  private ping() {
    logger.info('ping');
    this.consumerAlive = false;
    this.emitRequest({ topic: this.responseTopic, uri: 'ping', data: {} });
  }

  private onPong() {
    logger.info('pong');
    this.consumerAlive = true;
    this.lastPongTime = Date.now();
  }

  private sendRequestBase({
    transactionId = randomUUID(),
    topic,
    uri,
    data
  }: {
    transactionId?: string;
    topic: string;
    uri: string;
    data: unknown;
  }): void {
    const message = createMessage({
      transactionId,
      topic,
      uri,
      data,
      messageType: MessageType.REQUEST,
      responseDestination: {
        topic: this.responseTopic,
        uri: 'REQUEST_RESPONSE'
      }
    });

    const msgContent = JSON.stringify(message.message);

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
          logger.error(
            error,
            `send request ${transactionId}, message: ${msgContent} to topic ${message.topic} failed`
          );
          return;
        }

        logger.info(
          `send request ${transactionId}, message: ${msgContent} to topic ${message.topic} success`
        );
      }
    );
  }

  /**
   * Send a request and wait for the response
   * @param transactionId - The transaction ID of the request
   * @param topic - The topic to send the request to
   * @param uri - The URI of the request
   * @param data - The data of the request
   * @param timeout - The timeout of the request
   * @returns The response data
   */
  async sendRequest({
    transactionId = randomUUID(),
    topic,
    uri,
    data,
    timeout = 30000
  }: {
    transactionId?: string;
    topic: string;
    uri: string;
    data: unknown;
    timeout?: number;
  }): Promise<unknown> {
    return new Promise((resolve, reject) => {
      const timeoutHandle = setTimeout(() => {
        this.pendingMessages.delete(transactionId);
        logger.error(`request ${transactionId} timeout`);
        reject(new TimeoutError());
      }, timeout);

      this.pendingMessages.set(transactionId, {
        resolve,
        createdAt: Date.now(),
        timeout: timeoutHandle
      });

      this.sendRequestBase({ transactionId, topic, uri, data });
    });
  }

  /**
   * Emit a request not need to wait for the response
   * @param transactionId - The transaction ID of the request
   * @param topic - The topic to emit the request to
   * @param uri - The URI of the request
   * @param data - The data of the request
   */
  emitRequest({
    transactionId = randomUUID(),
    topic,
    uri,
    data
  }: {
    transactionId?: string;
    topic: string;
    uri: string;
    data: unknown;
  }): void {
    this.sendRequestBase({ transactionId, topic, uri, data });
  }

  messageHandler(message: StreamMessage<string, string, string, string>): void {
    if (message.value == null) {
      logger.warn('ignoring message with no value');
      return;
    }

    const latency = Date.now() - Number(message.timestamp);

    logger.info(`receive response: ${message.value}, latency: ${latency}ms`);

    try {
      if (
        message.timestamp != null &&
        message.timestamp > 0 &&
        this.expiredTime > 0 &&
        latency > this.expiredTime
      ) {
        logger.warn(
          `ignore this request because it is expired ${this.expiredTime} _ ${message.value}`
        );
        return;
      }

      const parsedMessage = JSON.parse(message.value) as Message;

      if (parsedMessage.uri === 'ping') {
        return this.onPong();
      }

      const request = this.pendingMessages.get(parsedMessage.transactionId);

      if (!request) {
        logger.warn(
          `ignore this request because it is not found ${parsedMessage.transactionId} (maybe timeout)`
        );
        return;
      }

      const duration = Date.now() - request.createdAt;
      logger.info(`request ${parsedMessage.transactionId} took ${duration}ms`);

      request.resolve(parsedMessage);
      clearTimeout(request.timeout);
      this.pendingMessages.delete(parsedMessage.transactionId);
    } catch (error) {
      logger.error(error, 'error while processing messages');
    }
  }
}
