package worker

func (b *Backend) RecordingCaptureEnabled() bool { return b.id.Durable }
