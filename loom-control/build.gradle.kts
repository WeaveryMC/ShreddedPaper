plugins {
    id("com.google.protobuf")
}

repositories {
    mavenCentral()
}

sourceSets {
    main {
        // Keep one implementation of the version-independent control client.
        java.srcDir(rootProject.file("loom-control-protocol/java/region-client/src/main/java"))
        proto.srcDir(rootProject.file("loom-control-protocol/proto"))
    }
    test {
        java.srcDir(rootProject.file("loom-control-protocol/java/region-client/src/test/java"))
    }
}

dependencies {
    implementation("io.grpc:grpc-netty-shaded:1.75.0")
    implementation("io.grpc:grpc-protobuf:1.75.0")
    implementation("io.grpc:grpc-stub:1.75.0")
    compileOnly("javax.annotation:javax.annotation-api:1.3.2")
    testImplementation(platform("org.junit:junit-bom:5.11.4"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

protobuf {
    protoc {
        artifact = "com.google.protobuf:protoc:3.25.8"
    }
    plugins {
        create("grpc") {
            artifact = "io.grpc:protoc-gen-grpc-java:1.75.0"
        }
    }
    generateProtoTasks {
        ofSourceSet("main").forEach {
            it.plugins {
                create("grpc")
            }
        }
    }
}

tasks.compileTestJava {
    doFirst {
        val testSources = sourceSets.test.get().allJava.files.filter { it.path.endsWith("LeaseTableTest.java") }
        require(testSources.size == 1) {
            "The pinned Loom submodule must provide exactly one LeaseTableTest.java; found $testSources"
        }
    }
}

tasks.test {
    useJUnitPlatform()
}
