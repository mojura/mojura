package mojura

type calls[T Value] []call[T]

func (c calls[T]) notifyAll(err error) {
	for i := range c {
		c[i].notify(err)
	}
}
