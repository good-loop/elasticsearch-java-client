package com.winterwell.es.client;

public final class TransformClient {
	
	private final ESHttpClient esc;

	public TransformClient(ESHttpClient esHttpClient) {
		esc = esHttpClient;
	}

	public TransformRequest prepareTransformPreview() {		
		return new TransformRequest(esc);
	}

	public TransformRequest prepareTransform(String transform_job) {
		return new TransformRequest(esc, transform_job, "PUT");
	}
	
	public TransformRequest prepareTransformStart(String transform_job) {
		return new TransformRequest(esc, transform_job+"/_start", "POST");
	}
	
	public TransformRequest prepareTransformStop(String transform_job) {
		return new TransformRequest(esc, transform_job+"/_stop", "POST");
	}

}
