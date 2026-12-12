// Starts Swagger UI on this server's API description. validatorUrl: null keeps
// the description off swagger.io's online validator, so the page calls only
// this server.
window.ui = SwaggerUIBundle({
  url: '/openapi.json',
  dom_id: '#swagger-ui',
  deepLinking: true,
  displayRequestDuration: true,
  validatorUrl: null,
});
