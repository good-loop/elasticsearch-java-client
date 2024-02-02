package com.winterwell.es.client;

import java.io.Flushable;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import com.winterwell.es.ESPath;
import com.winterwell.es.ESUtils;
import com.winterwell.es.client.admin.IndicesAdminClient;
import com.winterwell.es.fail.ESAliasException;
import com.winterwell.es.fail.ESException;
import com.winterwell.es.fail.ESIndexNotFoundException;
import com.winterwell.gson.JsonElement;
import com.winterwell.gson.JsonObject;
import com.winterwell.gson.JsonParser;
import com.winterwell.utils.Dep;
import com.winterwell.utils.FailureException;
import com.winterwell.utils.Utils;
import com.winterwell.utils.log.Log;
import com.winterwell.utils.time.Dt;
import com.winterwell.utils.time.StopWatch;
import com.winterwell.utils.time.TUnit;
import com.winterwell.web.ConfigException;
import com.winterwell.web.FakeBrowser;

/**
 * This object is thread safe. 
 * You can choose whether to get futures (via {@link #executeThreaded(ESHttpRequest)}), or just normal execute-in-the-current-thread
 * behaviour (via {@link #execute(ESHttpRequest)}).
 * @author daniel
 * @testedby {@link ESHttpClientTest}
 */
public class ESHttpClient implements Flushable {

	/**
	 * 
	 * @return e.g. "7.10.0"
	 * This will also set the config.esVersion field if it hasnt been set.
	 */
	public String getESVersion() {
		FakeBrowser fb = new FakeBrowser();
		fb.setTimeOut(config.esRequestTimeout); // 1 minute timeout
		fb.setDebug(debug);
//		fb.setRequestHeader("Content-Type", "application/json");
		String json = fb.getPage(config.getESUrl());
		JsonElement jelement = new JsonParser().parse(json);
	    JsonObject  jobject = jelement.getAsJsonObject();
	    jobject = jobject.getAsJsonObject("version");
	    String v = jobject.get("number").getAsString();
	    if (config.esVersion==0) {
		    String[] bits = v.split("\\.");
		    Double nv = Double.valueOf(bits[0]+"."+bits[1]);
		    config.esVersion = nv;
		}	    
	    return v;
	}

	public ESConfig getConfig() {
		return config;
	}
	
	/**
	 * You can optionally request a future.
	 */
	private static ListeningExecutorService threads;

	
	

	/**
	 * Call ES to check the connection is alive and well.
	 * This will call {@link #getESVersion()} so it will set config.esVersion if unset
	 * @throws ConfigException
	 */
	public void checkConnection() {
		// try 3 times
		Throwable cause = null;
		for(int i=0; i<3; i++) {
			try {
				getESVersion();
				// all fine :)
				return;
			} catch(Throwable ex) {
				cause = ex;
				Log.w("ES", ex);
				Utils.sleep(100 + i*500);
			}
		}
		// fail!
		throw new ConfigException("Failed with settings: "+config, "ES", cause);
	}

	List<String> servers;

	public List<String> getServers() {
		return servers;
	}

	private boolean closed;


	final ESConfig config;


	@Deprecated // set on requests
	public static boolean debug;

	public void setServer(String server) {
		this.servers = Collections.singletonList(server);
	}
	
	/**
	 * @warning This relies on Dep.get(ESConfig.class) 
	 */
	public ESHttpClient() {
		this(Dep.get(ESConfig.class));
	}
	
	public ESHttpClient(ESConfig config) {
		this.config = config;
		if (config==null) throw new NullPointerException("null config for ES");
		String s = config.esUrl;		
		servers = Arrays.asList(s);
	}

	/**
	 * @deprecated Equivalent to {@link #admin().indices()}
	 */
	public IndicesAdminClient getIndicesAdminClient() {
		return admin().indices();
	}

	public AdminClient admin() {
		return new AdminClient(this);
	}
	
	public TransformClient transform() {
		return new TransformClient(this);
	}
	
	/**
	 * Use a thread-pool to call async -- immediate response, future result.
	 * @param req
	 * @return
	 */
	ListenableFuture<ESHttpResponse> executeThreaded(final ESHttpRequest req) {
		CallES call;
		
		// HACK marker classes for VisualVM - dec 2021 debug OOM - delete when fixed
		if (req instanceof IndexRequest) {
			call = new IndexCallES(req);
		} else if (req instanceof UpdateRequest) {
			call = new UpdateCallES(req);
		}
		else call = new CallES(req);
		
		ListenableFuture<ESHttpResponse> future = getThreads().submit(call);
		return future;
	}
	
	public static ListeningExecutorService getThreads() {
		if (threads==null) {
			getThreads2();
		}
		return threads;
	}
	
	
	private static synchronized void getThreads2() {
		if (threads != null) return;
		ESConfig esc = Dep.getWithDefault(ESConfig.class, new ESConfig());
		int numThreads = Math.max(esc.numESThreads, 1);
		Log.d("ES", "make thread pool: "+numThreads);
		ExecutorService tpool = Executors.newFixedThreadPool(numThreads);
		if (tpool instanceof ThreadPoolExecutor) {
			tpool = MoreExecutors.getExitingExecutorService((ThreadPoolExecutor) tpool); // use this for daemon threads to avoid staying alive
		}
		threads = MoreExecutors.listeningDecorator(tpool);
	}


	/**
	 * Pass the call across threads. This will "preserve" stacktrace across threads for easier debugging.
	 */
	// ??: Would it be better to remove threading code from ESJC, and leave it to the application instead??
	class CallES implements Callable<ESHttpResponse> {
		
		@Override
		public String toString() {
			return "CallES["+req+"]";
		}
		private ESHttpRequest req;
		StackTraceElement[] trace;
		
		CallES(ESHttpRequest req) {		
			assert req != null;
			this.req=req;
			// Keep the caller's stacktrace for reporting on errors
			if (debug) {
				try {
					throw new Exception();
				} catch (Exception e) {
					trace = e.getStackTrace();
				}
			}
		}
		
		@Override
		public ESHttpResponse call() throws Exception {
			StopWatch sw = new StopWatch();
			int tries=0;
			try {
				Log.d(getClass().getSimpleName(), "Start ES request...");
				Thread.currentThread().setName("ESHttpClient (threaded): "+req);				
				assert req.retries+1 >= 1;
				ESHttpResponse r = null;
				for(; tries<req.retries+1; tries++) {
					r = req.doExecute(ESHttpClient.this);
					// success?
					if (r.getError()==null) return r;
					// pause before a retry to allow whatever the problem was to clear
					// but first retry is near instant
					Utils.sleep(5 + tries*tries*1000);
				}
				// fail
				if (trace!=null) {				
					r.getError().setStackTrace(trace);
				}
				return r;
			} catch(Throwable ex) {
				// This shouldn't generate errors -- but if it does, don't let them just get lost!
				Log.e("ES."+req, ex);
				throw Utils.runtime(ex);
			} finally {
				Log.d(getClass().getSimpleName(), "...end ES request "+sw.getTime()+" tries: "+tries);
			}
		}			
	}	
	/**
	 * HACK a marker for index-new-doc calls so we can see them in VisualVM
	 * @author daniel
	 */
	final class IndexCallES extends CallES {

		IndexCallES(ESHttpRequest req) {
			super(req);
		}
		
	}

	/**
	 * HACK a marker for index-new-doc calls so we can see them in VisualVM
	 * @author daniel
	 */
	final class UpdateCallES extends CallES {

		UpdateCallES(ESHttpRequest req) {
			super(req);
		}
		
	}

	@Override
	public String toString() {
		return "ESHttpClient[servers=" + servers + "]";
	}

	/**
	 * @deprecated go typeless
	 * Prepare to index (aka store or insert) a document!
	 * @param index
	 * @param type
	 * @param id
	 * @return an IndexRequestBuilder Typical usage: call setSource(), then get()
	 */
	public IndexRequest prepareIndex(String index, String type, String id) {
		return prepareIndex(new ESPath(index, type, id));
	}
	
	/**
	 * Prepare to index (aka store or insert) a document!
	 * @param index
	 * @param id
	 * @return an IndexRequestBuilder Typical usage: call setBodyDoc(), then get()
	 */
	public IndexRequest prepareIndex(String index, String id) {
		return prepareIndex(new ESPath(index, id));
	}

	public DeleteRequest prepareDelete(String esIndex, String esType, String id) {
		com.winterwell.es.client.DeleteRequest drb = new DeleteRequest(this);
		drb.setIgnoreError404(true);
		drb.setIndex(esIndex).setType(esType).setId(id);
		return drb;
	}
	
	public DeleteRequest prepareDelete(ESPath path) {
		return prepareDelete(path.index(), path.type, path.id);
	}

	/**
	 * @deprecated type is gone
	 * @param index
	 * @param type
	 * @param id
	 * @return
	 */
	public Map<String, Object> get(String index, String type, String id) {
		return get(index, id);
	}
	
	/**
	 * Convenience for using {@link GetRequest} to get a document (with no routing)
	 * @return source-as-map, or null if not found
	 * @throws 
	 */
	public Map<String, Object> get(String index, String id) throws ESException {
		GetRequest gr = new GetRequest(this);
		gr.setIndex(index).setId(id);
		gr.setSourceOnly(true);
		GetResponse r = gr.get();
		if ( ! r.isSuccess()) {
			// why not?
			Exception err = r.getError();
			if (err instanceof ESIndexNotFoundException) {
				return null; //404 - fine
			}
			if (err instanceof ESAliasException) {
				throw (ESException) err;
			}
			// odd!
			Log.e("ESJC", "return null from get "+index+"/"+id+" after "+err);
			return null;
		}
		return r.getSourceAsMap();
	}
	
	/**
	 * 
	 * @param path
	 * @return source-as-map, or null if not found
	 */
	public Map<String, Object> get(ESPath path) {
		return get(path.index(), path.type, path.id);
	}

	public <X> X get(String index, String type, String id, Class<X> class1) {
		GetRequest gr = new GetRequest(this);
		gr.setIndex(index).setType(type).setId(id);
		gr.setSourceOnly(true);
		GetResponse r = gr.get();
		if ( ! r.isSuccess()) return null;
		String json = r.getSourceAsString();
		X x = config.getGson().fromJson(json, class1);
		return x;
	}

	public <X> X get(ESPath<X> path, Class<X> class1) {
		return get(path.index(), path.type, path.id, class1);
	}

	
	/**
	 * Convenience for `new SearchRequestBuilder(this)`.
	 * Provided for drop-in similarity to the ES classes.
	 * @param index
	 * @return
	 */
	public SearchRequest prepareSearch(String index) {
		return new SearchRequest(this).setIndex(index);
	}

	public BulkRequest prepareBulk() {
		return new BulkRequest(this);
	}

	/**
	 * 
	 * @param scrollId
	 * @return
	 * @see SearchRequestScrollOverAll which is a wrapper for using this
	 */
	public SearchScrollRequest prepareSearchScroll(String scrollId) {
		return new SearchScrollRequest(this, scrollId, TUnit.MINUTE.dt);
	}
	
	public ClearScrollRequest prepareClearScroll() {
		return new ClearScrollRequest(this);
	}

	public void close() {
		if (closed) return;
//		threads.shutdown(); the threads are a shared static pool
		closed = true;
	}

	public UpdateRequest prepareUpdate(ESPath path) {
		UpdateRequest urb = new UpdateRequest(this);
		urb.setPath(path);
		return urb;
	}

	public IndexRequest prepareIndex(ESPath path) {
		IndexRequest urb = new IndexRequest(this);
		urb.setPath(path);
		return urb;
	}

	/**
	 * @deprecated does nothing yet
	 */
	@Override
	public void flush() {
		// what can we do to make sure all the CallES have been submitted??
	}

	/**
	 * @deprecated Moved to {@link TransformClient}
	 * Delete a transform job
	 * @param transform_job
	 * @return
	 */
	public TransformRequest prepareTransformDelete(String transform_job) {
		return new TransformRequest(this, transform_job, "DELETE");
	}

	/**
	 * See {@link SearchRequest#setPointInTime(String, Dt)}
	 * @param index
	 * @param keep_alive
	 * @return
	 */
	public String getPointInTime(String index, Dt keep_alive) {
		return getPointInTime(new String[] {index}, keep_alive);
	}
	
	/**
	 * The more flexible but less used version of {@link #getPointInTime(String, Dt)}
	 * @param indices
	 * @param keep_alive
	 * @return
	 */
	public String getPointInTime(String[] indices, Dt keep_alive) {
		String ka = ESUtils.dtToString(keep_alive);
		ESHttpRequest r = new ESHttpRequest<>(this, "_pit");
		r.method = "POST";
		r.setDebug(debug);
		r.setIndices(indices);
		r.getParams().put("keep_alive", ka);
		IESResponse response = r.get().check();
		String pit = (String) response.getParsedJson().get("id");
		if (Utils.isBlank(pit)) {
			throw new FailureException();
		}
		return pit;
	}

	/**
	 * When a search with a PIT is done, best practice is to close the PIT to release server resources.
	 * @param pointInTime
	 */
	public void closePointInTime(String pointInTime) {
		ESHttpRequest r = new ESHttpRequest<>(this, "_pit");
		r.setIndices();
		r.method = "DELETE";
		r.setDebug(debug);
		r.body().put("id", pointInTime);
		IESResponse response = r.get().check();
		String json = response.getJson();
	}
	
}
