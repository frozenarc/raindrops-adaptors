/*
 * Copyright 2026 Manan V. Panchal
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.frozenarc.raindrops.adaptors.codec;


import com.fasterxml.jackson.databind.ObjectMapper;
import org.frozenarc.raindrops.core.codec.CodecException;
import org.frozenarc.raindrops.core.codec.EventCodec;

import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * Author: manan
 */
public class JacksonEventCodec implements EventCodec {

    private final ObjectMapper mapper;

    public JacksonEventCodec(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public byte[] encode(Object event) throws CodecException {
        try {
            return mapper.writeValueAsBytes(event);
        } catch (IOException e) {
            throw new CodecException("Unable to encode " + event.getClass().getName(), e);
        }
    }

    @Override
    public Object decode(byte[] raw, Class<?> eventClass) throws CodecException {
        try {
            return mapper.readValue(raw, eventClass);
        } catch (IOException e) {
            throw new CodecException("Unable to decode into " + eventClass.getName(), e);
        }
    }
}
