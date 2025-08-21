import pino, { DestinationStream } from 'pino';

const createLogger = () => {
  const isDev = process.env.NODE_ENV !== 'production';

  // eslint-disable-next-line @typescript-eslint/no-unsafe-assignment
  const transport: DestinationStream = pino.transport({
    targets: [
      {
        target: 'pino-pretty',
        options: {
          singleLine: true,
          translateTime: 'SYS:standard'
        }
      }
    ]
  });

  return pino(
    {
      level: isDev ? 'debug' : 'info',
      base: null
    },
    transport
  );
};

const logger = createLogger();

export { logger };
