# Keep UniFFI & JNA native bindings intact for release builds
-keep class uniffi.jetvee_engine.** { *; }
-keepclassmembers class uniffi.jetvee_engine.** { *; }
-keep class com.sun.jna.** { *; }
-keepclassmembers class * extends com.sun.jna.** { *; }
-dontwarn com.sun.jna.**
-dontwarn java.awt.**
