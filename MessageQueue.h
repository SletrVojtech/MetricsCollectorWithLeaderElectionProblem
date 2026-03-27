#pragma once
#include <queue>
#include <mutex>
#include <condition_variable>
#include <optional>
#include <iostream>

template <class T>
class MessageQueue
{
    std::queue<T> queue;
    std::condition_variable work;
    std::mutex m;
    bool stopped = false;

public:

    /*
    Adds a new message into the queue.
    Parameter message - Source object that is copied into the queue.
    */
    void addMessage(const T &message)
    {
        {
            std::lock_guard<std::mutex> lock(m);
            queue.push(message);
        }

        work.notify_one();
    }

    /*
    A blocking call that returns one message.
    */
    T getMessage()
    {
        std::unique_lock<std::mutex> lock(m);
        while (queue.empty() && !stopped)
            work.wait(lock);
        if (stopped && queue.empty())
            return T();
        T temp = std::move(queue.front());
        queue.pop();
        return temp;
    }

    /*
    Non-blocking method that returns a object if queue is non-empty.
    */
    std::optional<T> getMessageAsync()
    {
        std::lock_guard<std::mutex> lock(m);
        if (queue.empty())
            return std::nullopt;
        auto temp = std::make_optional<T>(queue.front());
        queue.pop();
        return temp;
    }

    void stop()
    {
        {
            std::lock_guard<std::mutex> lock(m);
            stopped = true;
        }
        work.notify_all();
    }
};