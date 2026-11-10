package com.lantz.ingest;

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
    var candidates = scanner.findCandidateComponents("com.lantz.ingest");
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
