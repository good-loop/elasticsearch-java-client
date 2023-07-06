
package com.winterwell.es;

import java.util.ArrayList;
import java.util.List;

import com.winterwell.bob.BuildTask;
import com.winterwell.bob.tasks.MavenDependencyTask;
import com.winterwell.bob.wwjobs.BuildHacks;
import com.winterwell.bob.wwjobs.BuildWinterwellProject;
import com.winterwell.web.app.KServerType;

public class BuildESJavaClient extends BuildWinterwellProject {

	/**
	 * Should match ESConfig (separate for easier build dependencies)
	 */
	public static final String CLIENT_VERSION = "1.2.3"; // Jun 2023
	
	public BuildESJavaClient() {
		super("elasticsearch-java-client");
		setIncSrc(true);
		setVersion(CLIENT_VERSION);
	}

	@Override
	public List<BuildTask> getDependencies() {
		List<BuildTask> deps = new ArrayList(super.getDependencies());
				
		MavenDependencyTask mdt = new MavenDependencyTask();
		mdt.addDependency("com.google.guava", "guava", "30.1-jre");
		mdt.setIncSrc(BuildHacks.getServerType()==KServerType.LOCAL);		
		deps.add(mdt);

		// TODO
//		File depdir = new File(projectDir, MavenDependencyTask.MAVEN_DEPENDENCIES_FOLDER);
//		UpdateEclipseClasspathTask uect = new UpdateEclipseClasspathTask(
//				new EclipseClasspath(projectDir), depdir);		
//		deps.add(uect);
		
		return deps;
	}
	
	@Override
	public void doTask() throws Exception {
		super.doTask();		
	}

}
