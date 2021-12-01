package com.winterwell.es.client;

import com.winterwell.web.WebEx;

/**
 * @tested {@link DeleteRequestBuilderTest}
 * @author daniel
 * @see DeleteByQueryRequest
 */
public class DeleteRequest extends ESHttpRequest<DeleteRequest, IESResponse> {

	private boolean ignoreE404;

	public DeleteRequest(ESHttpClient hClient) {
		super(hClient, null);
		method = "DELETE";
		setType("_doc"); // the new ESv7 omni-type
	}
	
	@Override
	protected ESHttpResponse doExecute(ESHttpClient esjc) {
		assert ! id.isEmpty() : "Must provide an id to delete"; // safety check
		// do it
		ESHttpResponse res = super.doExecute(esjc);
		// 404?
		if (ignoreE404 && res.getError() instanceof WebEx.E404) {
			// We tried to delete seomthing that didn't exist -- which is OK
			ESHttpResponse res2 = new ESHttpResponse(this, null, null);
			return res2;
		}
		return res;
	}

	public void setIgnoreError404(boolean b) {
		ignoreE404 = b;
	}

}
