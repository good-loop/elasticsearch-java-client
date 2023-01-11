
package com.winterwell.es;

import java.util.ArrayList;
import java.util.List;

import com.winterwell.bob.BuildTask;
import com.winterwell.bob.tasks.MavenDependencyTask;
import com.winterwell.bob.wwjobs.BuildHacks;
import com.winterwell.bob.wwjobs.BuildWinterwellProject;
import com.winterwell.web.app.KServerType;

public class BuildESJavaClient extends BuildWinterwellProject {

	public BuildESJavaClient() {
		super("elasticsearch-java-client");
		setIncSrc(true);
		setVersion("1.2.0-ES7/8");  // Jan 2023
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
