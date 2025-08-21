import { Response } from '../modules/kafka/types';

export enum ERROR_CODES {
  INTERNAL_SERVER_ERROR = 'INTERNAL_SERVER_ERROR',
  URI_NOT_FOUND = 'URI_NOT_FOUND',
  INVALID_PARAMETER = 'INVALID_PARAMETER',
  FIELD_REQUIRED = 'FIELD_REQUIRED',
  VALUE_INVALID = 'VALUE_INVALID',
  TIMEOUT_ERROR = 'TIMEOUT_ERROR',
  UNAUTHORIZED = 'UNAUTHORIZED',
  OBJECT_NOT_FOUND = 'OBJECT_NOT_FOUND',
  SECOND_FACTOR_REQUIRED = 'SECOND_FACTOR_REQUIRED'
}

export class BaseError extends Error {
  constructor(
    public code: string = ERROR_CODES.INTERNAL_SERVER_ERROR,
    public message: string = 'Internal server error',
    public data: Record<string, unknown> = {}
  ) {
    super(message);
  }

  toResponse(): Response {
    return {
      status: {
        code: this.code,
        message: this.message,
        data: this.data
      }
    };
  }

  static toResponseFromError(error: BaseError): Response {
    return {
      status: {
        code: error.code,
        message: error.message,
        data: error.data
      }
    };
  }
}

export class UriNotFoundError extends BaseError {
  constructor(uri: string) {
    super(ERROR_CODES.URI_NOT_FOUND, `URI not found: ${uri}`);
  }
}

export class TimeoutError extends BaseError {
  constructor(message: string = 'Timeout error') {
    super(ERROR_CODES.TIMEOUT_ERROR, message);
  }
}

export class InvalidParameterError extends BaseError {
  constructor(
    message: string = 'Invalid parameter',
    data: Record<string, unknown> = {}
  ) {
    super(ERROR_CODES.INVALID_PARAMETER, message, data);
  }
}
