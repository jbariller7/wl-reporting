// Native Netlify Functions avoid the Lambda compatibility environment size cap.
// The reporting endpoints only consume the method and UTF-8 request body.
export function httpEndpoint(handle) {
  return async request => {
    const { statusCode, headers, body } = await handle({
      httpMethod: request.method,
      body: await request.text()
    });
    return new Response(body, { status: statusCode, headers });
  };
}
