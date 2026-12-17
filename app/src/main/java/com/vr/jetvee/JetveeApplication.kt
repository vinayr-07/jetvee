package com.vr.jetvee

import android.app.Application
import com.vr.jetvee.engine.EngineBridge

class JetveeApplication : Application() {
    override fun onCreate() {
        super.onCreate()
        EngineBridge.initialize(this)
    }
}
