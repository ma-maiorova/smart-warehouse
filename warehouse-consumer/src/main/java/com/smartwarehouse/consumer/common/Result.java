package com.smartwarehouse.consumer.common;

public sealed interface Result<T> permits Result.Ok, Result.Err {

    record Ok<T>(T value) implements Result<T> {}
    record Err<T>(AppError error) implements Result<T> {}

    static <T> Result<T> ok(T value)         { return new Ok<>(value); }
    static <T> Result<T> err(AppError error) { return new Err<>(error); }
    static Result<Void> ok()                 { return new Ok<>(null); }

    default boolean isOk()  { return this instanceof Ok; }
    default boolean isErr() { return this instanceof Err; }
}
