package com.winterwell.es.client;

/**
 * If you run a 2nd transform with the same destination -- it will remove previous data. 
 * 
 * @author daniel
 *
 */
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

	public TransformRequest prepareTransformStats(String transform_job) {
		return new TransformRequest(esc, transform_job+"/_stats", "GET");
	}
	
	/**
	 * Delete a transform job
	 * @param transform_job
	 * @return
	 */
	public TransformRequest prepareTransformDelete(String transform_job) {
		return new TransformRequest(esc, transform_job, "DELETE");
	}
}
