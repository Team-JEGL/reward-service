package com.github.teamjegl.reward

import com.github.teamjegl.reward.application.LevelPolicySettings
import org.springframework.boot.SpringApplication
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.EnableConfigurationProperties

@SpringBootApplication
@EnableConfigurationProperties(LevelPolicySettings::class)
class RewardApplication

@Suppress("SpreadOperator")
fun main(args: Array<String>) {
    SpringApplication(RewardApplication::class.java).run(*args)
}
