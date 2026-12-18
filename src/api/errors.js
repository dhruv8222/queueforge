// An error with a chosen HTTP response. Anything else thrown becomes a 500.
export class ApiError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

export const invalidRequest = (message) => new ApiError(400, 'INVALID_REQUEST', message);
