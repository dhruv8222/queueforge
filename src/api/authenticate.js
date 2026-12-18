// Every request passes through here. v1 checks nothing.
// In v2, this will check an API key and set the project that key belongs to.
export function authenticate(req, res, next) {
  req.project = 'default';
  next();
}
