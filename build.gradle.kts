plugins {
    `java-library`
    `maven-publish`
}

group = "com.winterwell"
version = "1.1.0-ES7"

repositories {
    mavenCentral()
    mavenLocal()
}

dependencies {
    implementation("com.winterwell","utils","1.3.2")
    implementation("com.winterwell","flexi-gson","1.2.2")
    implementation("com.winterwell","web","1.1.4")
    implementation("com.google.guava", "guava", "30.1-jre")

    testImplementation("junit","junit","4.13.2")
}

java.sourceSets["main"].java {
    srcDir("src")
}

java.sourceSets["test"].java {
    srcDir("test")
}

publishing {
    publications {
        create<MavenPublication>("maven") {
            from(components["java"])
        }
    }
}