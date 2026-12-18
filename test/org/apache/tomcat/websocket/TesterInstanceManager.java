/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.tomcat.websocket;

import java.lang.reflect.InvocationTargetException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import javax.naming.NamingException;

import org.apache.tomcat.InstanceManager;

/**
 * An instance manager that, like the instance managers provided by CDI integrations, holds a reference to every
 * instance it creates or registers until that instance is destroyed. Tests use it to check that the WebSocket
 * implementation releases every instance it obtained from the instance manager.
 */
public class TesterInstanceManager implements InstanceManager {

    private final Map<Object,Boolean> liveInstances = Collections.synchronizedMap(new IdentityHashMap<>());
    private final Map<Class<?>,Integer> createdCounts = new ConcurrentHashMap<>();


    @Override
    public Object newInstance(Class<?> clazz) throws IllegalAccessException, InvocationTargetException,
            NamingException, InstantiationException, IllegalArgumentException, NoSuchMethodException,
            SecurityException {
        Object instance = clazz.getConstructor().newInstance();
        newInstance(instance);
        return instance;
    }


    @Override
    public Object newInstance(String className) throws IllegalAccessException, InvocationTargetException,
            NamingException, InstantiationException, ClassNotFoundException, IllegalArgumentException,
            NoSuchMethodException, SecurityException {
        return newInstance(className, Thread.currentThread().getContextClassLoader());
    }


    @Override
    public Object newInstance(String fqcn, ClassLoader classLoader) throws IllegalAccessException,
            InvocationTargetException, NamingException, InstantiationException, ClassNotFoundException,
            IllegalArgumentException, NoSuchMethodException, SecurityException {
        return newInstance(classLoader.loadClass(fqcn));
    }


    @Override
    public void newInstance(Object o) {
        liveInstances.put(o, Boolean.TRUE);
        createdCounts.merge(o.getClass(), Integer.valueOf(1), (a, b) -> Integer.valueOf(a.intValue() + b.intValue()));
    }


    @Override
    public void destroyInstance(Object o) {
        liveInstances.remove(o);
    }


    /**
     * @param clazz The class of interest
     *
     * @return the number of instances of the given class created or registered by this instance manager
     */
    public int getCreatedCount(Class<?> clazz) {
        Integer count = createdCounts.get(clazz);
        return count == null ? 0 : count.intValue();
    }


    /**
     * @param clazz The class of interest
     *
     * @return the number of instances of the given class created or registered by this instance manager that have not
     *             yet been destroyed
     */
    public int getLiveCount(Class<?> clazz) {
        int count = 0;
        synchronized (liveInstances) {
            for (Object instance : liveInstances.keySet()) {
                if (instance.getClass() == clazz) {
                    count++;
                }
            }
        }
        return count;
    }
}
