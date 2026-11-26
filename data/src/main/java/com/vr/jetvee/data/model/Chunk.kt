package com.vr.jetvee.data.model

data class Chunk(
    val id: String,
    val downloadId: String,
    val index: Int,
    val startOffset: Long,
    val endOffset: Long,
    val writtenBytes: Long,
    val isCompleted: Boolean
)
