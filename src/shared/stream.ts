export async function* streamChunks<T>(
    stream: ReadableStream<T>
): AsyncGenerator<T> {
    const reader = stream.getReader();
    let finished = false;

    try {
        while (true) {
            const { value, done } = await reader.read();

            if (done) {
                finished = true;
                return;
            }

            yield value;
        }
    } finally {
        try {
            if (!finished) {
                await reader.cancel().catch(() => undefined);
            }
        } finally {
            reader.releaseLock();
        }
    }
}
