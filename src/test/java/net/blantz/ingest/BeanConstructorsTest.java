/*
 * Copyright (C) 2026 Brian Lantz
 *
 * This program is free software: you can redistribute it and/or modify it under
 * the terms of the GNU General Public License as published by the Free Software
 * Foundation, either version 3 of the License, or (at your option) any later
 * version.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT ANY
 * WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS FOR A
 * PARTICULAR PURPOSE. See the GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License along with
 * this program. If not, see <https://www.gnu.org/licenses/>.
 */
package net.blantz.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Constructor;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;

/**
 * Guards against a bean that Spring can't construct: a component with a second (test-seam)
 * constructor must mark the one Spring should use with {@code @Autowired}, or startup fails with
 * "No default constructor found". Unit tests that build beans by hand never see that failure.
 */
class BeanConstructorsTest {

  @Test
  void everyComponentWithSeveralConstructorsMarksOneAutowired() throws ClassNotFoundException {
    ClassPathScanningCandidateComponentProvider scanner =
        new ClassPathScanningCandidateComponentProvider(true);
    var candidates = scanner.findCandidateComponents("net.blantz.ingest");
    assertThat(candidates).isNotEmpty();
    for (BeanDefinition candidate : candidates) {
      Class<?> type = Class.forName(candidate.getBeanClassName());
      Constructor<?>[] constructors = type.getDeclaredConstructors();
      if (constructors.length > 1) {
        long autowired =
            Arrays.stream(constructors).filter(c -> c.isAnnotationPresent(Autowired.class)).count();
        assertThat(autowired).as("@Autowired constructors on %s", type.getName()).isEqualTo(1);
      }
    }
  }
}
