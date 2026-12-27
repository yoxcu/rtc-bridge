package sigtest

import (
	"slices"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

// The Call's video: pkg/sig's methods, and the caller's side for the test to play
// (PeerFrame, PeerCamera, PeerKeyRequest, PeerLimit), each running the handler on the
// test's goroutine.

// SetVideo sets the handler; once it returns, the previous one is not called any more.
func (c *Call) SetVideo(h sig.VideoHandler) {
	c.hooks.Lock()
	defer c.hooks.Unlock()
	c.handler = h
}

// videoErr is pkg/sig's gate for our video; c.mu is held.
func (c *Call) videoErr() error {
	switch {
	case c.end.Kind != 0:
		return sig.ErrEnded
	case c.info.Accepted.IsZero():
		return sig.ErrNotAccepted
	}
	return nil
}

// SetCamera tells the caller our camera's state (Cameras).
func (c *Call) SetCamera(on bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.videoErr(); err != nil {
		return err
	}
	c.cameras = append(c.cameras, on)
	return nil
}

// SendVideo sends the caller a frame (Frames).
func (c *Call) SendVideo(f media.VideoFrame) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.videoErr(); err != nil {
		return err
	}
	c.frames = append(c.frames, f)
	c.video.TxFrames++
	return nil
}

// RequestKeyframe asks the caller for a key frame (KeyRequests).
func (c *Call) RequestKeyframe() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.videoErr() == nil {
		c.keyRequests++
	}
}

// PeerFrame is a frame of the caller's camera: dropped before our accept and after the end.
func (c *Call) PeerFrame(f media.VideoFrame) {
	c.mu.Lock()
	err := c.videoErr()
	if err == nil {
		c.video.Rx.Frames++
		c.video.RxBytes += len(f.AU)
		if f.Key() {
			c.video.Rx.KeyFrames++
		}
	}
	c.mu.Unlock()
	c.hooks.Lock()
	defer c.hooks.Unlock()
	if err == nil && c.handler.Frame != nil {
		c.handler.Frame(f)
	}
}

// PeerCamera is the caller's status with its camera's state, in Info too; only a change
// reaches the handler.
func (c *Call) PeerCamera(on bool) {
	status := "audio=on video=off screen=-"
	if on {
		status = "audio=on video=on screen=-"
	}
	c.mu.Lock()
	c.info.PeerStatus = status
	c.mu.Unlock()
	c.hooks.Lock()
	defer c.hooks.Unlock()
	if on == c.camera {
		return
	}
	c.camera = on
	if c.handler.Camera != nil {
		c.handler.Camera(on)
	}
}

// PeerKeyRequest is the caller wanting a key frame of ours, at any time.
func (c *Call) PeerKeyRequest() {
	c.hooks.Lock()
	defer c.hooks.Unlock()
	if c.handler.KeyRequest != nil {
		c.handler.KeyRequest()
	}
}

// PeerLimit is a new send limit.
func (c *Call) PeerLimit(bps int) {
	c.hooks.Lock()
	defer c.hooks.Unlock()
	if c.handler.Bitrate != nil {
		c.handler.Bitrate(bps)
	}
}

// Cameras lists what SetCamera told the caller, in order.
func (c *Call) Cameras() []bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.cameras)
}

// Frames lists the frames the caller got, in order.
func (c *Call) Frames() []media.VideoFrame {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.frames)
}

// KeyRequests counts what RequestKeyframe asked of the caller.
func (c *Call) KeyRequests() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.keyRequests
}
