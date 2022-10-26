package com.winterwell.es.fail;

import com.winterwell.web.WebEx;

/**
 * You tried to make something new -- but the index|transform|whatever already exists, which
 * blocked things.
 * @author daniel
 *
 */
public class ESAlreadyExistsException extends WebEx.E40X implements IElasticException {

	public ESAlreadyExistsException(String msg) {
		super(400, null, msg);
	}

	private static final long serialVersionUID = 1L;

}
