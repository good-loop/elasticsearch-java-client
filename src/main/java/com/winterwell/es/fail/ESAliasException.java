package com.winterwell.es.fail;

/**
 * Something wrong with alias setup or the usage.
 * 
 * Note: You CANNOT get by ID from a multi-index alias! But you can query by id, which works.
 * 
 * @author daniel
 *
 */
public class ESAliasException extends ESException {

	public ESAliasException(String msg) {
		super(msg);
	}

	private static final long serialVersionUID = 1L;

}
